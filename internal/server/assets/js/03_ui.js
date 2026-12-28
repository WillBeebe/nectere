(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const FP = root.__nectereFormatPolicy;
  const { qs, esc, trim, redactPaths, _clampUtf8 } = N.fmt;
  const cu = (v, n) => (_clampUtf8 ? _clampUtf8(String(v ?? ''), n) : String(v ?? '').slice(0, n));
  const cul = (v, n) => cu(String(v ?? '').toLowerCase(), n);
  const U = (N._uiInternals = {});
  const effectiveMeshPlacementPolicy = (...a) => U.effectiveMeshPlacementPolicy(...a);
  const getMeshPlacementPolicy = (...a) => U.getMeshPlacementPolicy(...a);
  const ensureMeshPrefsLoaded = (...a) => U.ensureMeshPrefsLoaded(...a);
  const bindMeshPolicyControls = (...a) => U.bindMeshPolicyControls(...a);
  const getProgressStyle = (...a) => U.getProgressStyle(...a);

  const MAX_CONCURRENT_TOASTS = 5;
  const uiDomKeyCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const toastDismissFns = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  function setHtmlIfChanged(el, html) {
    if (!el) return false;
    if (uiDomKeyCache && uiDomKeyCache.get(el) === html) return false;
    el.innerHTML = html;
    if (uiDomKeyCache) uiDomKeyCache.set(el, html);
    return true;
  }
  function clearHtml(el) {
    if (!el) return;
    if (uiDomKeyCache) uiDomKeyCache.delete(el);
    el.innerHTML = '';
  }

  let toastSeq = 0;
  let meshProtoOpen = false;
  const expandedMeshPeers = new Set();
  const boundMeshEls = typeof WeakSet !== 'undefined' ? new WeakSet() : null;

  function findMeshPeerToggle(target) {
    if (!target || typeof target !== 'object') return null;
    if (typeof target.closest === 'function') {
      const found = target.closest('[data-mesh-peer-toggle]');
      if (found) return found;
    }
    let cur = target;
    while (cur && typeof cur === 'object') {
      if (cur.dataset?.meshPeerToggle !== undefined && cur.dataset.meshPeerToggle !== '') return cur;
      const attr = typeof cur.getAttribute === 'function' ? cur.getAttribute('data-mesh-peer-toggle') : null;
      if (attr) return cur;
      cur = cur.parentNode || null;
    }
    return null;
  }

  function findMeshPeerRow(toggleEl, stopAt) {
    if (!toggleEl || typeof toggleEl !== 'object') return null;
    if (typeof toggleEl.closest === 'function') {
      const found = toggleEl.closest('.mesh-peer-row');
      if (found) return found;
    }
    let cur = toggleEl.parentNode || null;
    while (cur && cur !== stopAt) {
      if (cur.classList?.contains?.('mesh-peer-row')) return cur;
      cur = cur.parentNode || null;
    }
    return null;
  }

  function toggleMeshPeerFromEl(toggleEl, peersEl) {
    const row = findMeshPeerRow(toggleEl, peersEl);
    const peerKey = String(
      toggleEl?.dataset?.meshPeerToggle
      || (typeof toggleEl?.getAttribute === 'function' ? toggleEl.getAttribute('data-mesh-peer-toggle') : '')
      || row?.dataset?.peerKey
      || (typeof row?.getAttribute === 'function' ? row.getAttribute('data-peer-key') : '')
      || ''
    );
    if (!peerKey) return;
    const nextExpanded = !expandedMeshPeers.has(peerKey);
    if (nextExpanded) expandedMeshPeers.add(peerKey);
    else expandedMeshPeers.delete(peerKey);
    row?.classList?.toggle?.('is-expanded', nextExpanded);
    toggleEl?.setAttribute?.('aria-expanded', String(nextExpanded));
    const popover = qs('freshness-popover');
    if (popover && !popover.classList?.contains?.('hidden')) {
      if (typeof requestAnimationFrame === 'function') {
        requestAnimationFrame(() => clampPopover(popover));
      } else {
        clampPopover(popover);
      }
    }
  }

  function bindMeshPeersToggle(peersEl) {
    if (!peersEl || typeof peersEl.addEventListener !== 'function') return;
    if (boundMeshEls?.has(peersEl)) return;
    boundMeshEls?.add(peersEl);
    peersEl.addEventListener('click', (e) => {
      const toggleEl = findMeshPeerToggle(e?.target);
      if (!toggleEl) return;
      e?.stopPropagation?.();
      toggleMeshPeerFromEl(toggleEl, peersEl);
    });
    peersEl.addEventListener('keydown', (e) => {
      if (!e || e.ctrlKey || e.metaKey || e.altKey) return;
      if (e.key !== 'Enter' && e.key !== ' ' && e.key !== 'Spacebar') return;
      const toggleEl = findMeshPeerToggle(e.target);
      if (!toggleEl) return;
      e.preventDefault?.();
      e.stopPropagation?.();
      toggleMeshPeerFromEl(toggleEl, peersEl);
    });
  }
  function showToast(message, opts = {}) {
    const region = qs('toast-region');
    if (!region) return;
    while (region.children && region.children.length >= MAX_CONCURRENT_TOASTS) {
      const oldest = region.firstElementChild || region.children[0];
      if (!oldest) break;
      const evict = toastDismissFns?.get(oldest);
      if (typeof evict === 'function') {
        const beforeLen = region.children.length;
        evict();
        if (region.children.length >= beforeLen) break;
      } else if (oldest.parentNode) oldest.parentNode.removeChild(oldest);
      else if (typeof oldest.remove === 'function') oldest.remove();
      else break;
    }
    const { variant = 'info', undoLabel = '', onUndo = null, durationMs = 4600 } = opts;
    const tone = ['ok', 'warn', 'err', 'input', 'recover', 'review', 'info', 'active', 'sealed', 'muted'].includes(variant) ? variant : 'info';
    const id = ++toastSeq;
    const el = document.createElement('div');
    el.className = `toast ${variant} callout callout-${tone}`;
    el.dataset.toastId = String(id);

    const glyphWrap = document.createElement('span');
    glyphWrap.className = 'callout-glyph';
    glyphWrap.setAttribute?.('aria-hidden', 'true');
    if (N.dom?.calloutGlyphSvg) glyphWrap.innerHTML = N.dom.calloutGlyphSvg(tone, 14);
    el.appendChild(glyphWrap);

    const text = document.createElement('span');
    text.className = 'callout-body';
    text.textContent = message;
    el.appendChild(text);

    let timer = null;
    const dismiss = () => {
      toastDismissFns?.delete(el);
      if (timer) {
        clearTimeout(timer);
        timer = null;
      }
      if (el.parentNode) el.parentNode.removeChild(el);
      else if (typeof el.remove === 'function') el.remove();
    };
    toastDismissFns?.set(el, dismiss);

    if (undoLabel && typeof onUndo === 'function') {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'btn-secondary btn-sm';
      btn.textContent = undoLabel;
      btn.addEventListener('click', async () => {
        btn.disabled = true;
        btn.textContent = 'Undoing…';
        try {
          await onUndo();
          dismiss();
        } catch (err) {
          btn.disabled = false;
          btn.textContent = undoLabel;
          showToast(`Undo failed: ${N.fmt.redactPaths(err.message)}`, { variant: 'err' });
        }
      });
      el.appendChild(btn);
    }

    region.appendChild(el);
    timer = setTimeout(dismiss, durationMs);
  }

  let announceTimer = null;
  const announceQueue = [];
  function announceMilestone(message) {
    const clean = String(message || '').trim();
    if (!clean) return;
    announceQueue.push(clean);
    if (announceTimer) return;
    announceTimer = setTimeout(() => {
      announceTimer = null;
      const region = qs('graph-live-region');
      if (!region) {
        announceQueue.length = 0;
        return;
      }
      const batch = announceQueue.splice(0, 3);
      const extra = announceQueue.length;
      announceQueue.length = 0;
      region.textContent = extra ? `${batch.join('. ')}. ${extra} more updates.` : batch.join('. ');
    }, 240);
  }

  const fallbackStatus = { authExpired: false, outageMessage: '' };

  function getHealthSlice() {
    if (N.store) return N.store.getState().health;
    const st = N.state || {};
    return {
      data: st.health || null,
      models: st.models || [],
      streamMode: st.streamMode || 'polling',
      lastSyncAt: st.lastSyncAt || 0,
      consecutiveErrors: st.consecutiveErrors || 0,
      authExpired: fallbackStatus.authExpired,
      outageMessage: fallbackStatus.outageMessage,
    };
  }

  function getMeshSlice() {
    if (N.store) return N.store.getState().mesh;
    const st = N.state || {};
    return {
      snap: st.federationMesh || null,
      error: st.federationError || '',
      updatedAt: st.federationUpdatedAt || 0,
    };
  }

  const isCredentialErrorText = (msg) => Boolean(FP && FP.is_credential_error_text(cu(String(msg || '').trim(), 512)));

  function compactPeerId(raw) {
    const s = String(raw || '').trim();
    if (!s) return 'peer';
    if (s.length <= 16) return s;
    if (/^[a-z0-9]{24,}$/i.test(s)) return `${s.slice(0, 8)}…${s.slice(-4)}`;
    return trim(s, 18);
  }

  const isPeerOnline = (p) => Boolean(p && typeof p === 'object' && FP && FP.is_peer_online(p.online === true, cul(p.state, 64)));
  const isPeerAuthError = (p) => Boolean(p && typeof p === 'object' && FP && FP.is_peer_auth_error(isPeerOnline(p), p.hello_verified !== false, cu(p.state, 256), cu(p.ineligible_reason, 256), cu(p.error, 256)));
  const isPeerDegraded = (p) => !p || typeof p !== 'object' || Boolean(FP && FP.is_peer_degraded(isPeerOnline(p), isPeerAuthError(p), cul(p.state, 64), cul(p.ineligible_reason, 64)));

  function formatBytesCompact(raw) {
    const n = Number(raw);
    if (!Number.isFinite(n) || n <= 0 || !FP) return '0B';
    const b = FP.format_bytes_compact_parts(Math.min(n, 1e15));
    return b.use_tenths ? `${(b.val_tenths / 10).toFixed(1)}${b.unit}` : `${b.val_tenths}${b.unit}`;
  }

  function formatPeerDisplayName(p) {
    const hostLabel = String(p?.host_label || p?.profile_name || '').trim();
    const shortId = String(p?.peer_short_id || compactPeerId(p?.peer_number || p?.peer_pub_id || '')).trim();
    return {
      hostLabel,
      shortId,
      primary: hostLabel || shortId || 'peer',
      showIdChip: Boolean(hostLabel && shortId && hostLabel !== shortId),
    };
  }

  function computeFederationSummary() {
    const meshSlice = getMeshSlice();
    const authExpired = Boolean(getHealthSlice().authExpired);
    const snap = meshSlice.snap;
    const errText = String(meshSlice.error || '').trim();
    const configured = Boolean(snap && snap.configured);
    const bridgeState = configured ? String(snap?.bridge_state || '').trim().toLowerCase() : '';
    const reconnectAttempt = configured ? Number(snap?.reconnect_attempt || 0) : 0;
    const lastError = configured ? String(snap?.last_error || '').trim() : '';
    const nextRetryAt = configured ? String(snap?.next_retry_at || '').trim() : '';
    const peers = Array.isArray(snap?.peers) ? snap.peers : [];
    const totalCount = Math.max(Number(snap?.count || 0), peers.length);
    const onlineCount = peers.length ? peers.filter(isPeerOnline).length : Number(snap?.eligible_count || 0);
    const eligibleCount = Number(snap?.eligible_count ?? peers.filter((p) => p && p.eligible).length);
    const degradedPeers = peers.filter(isPeerDegraded);
    const dualLaneEnabled = Boolean(snap?.dual_lane_enabled);
    const outcomesNegotiated = Boolean(snap?.outcomes_negotiated);
    const gitRefPeers = peers.filter((p) => Boolean(p && (p.supports_git_ref_remote || p.git_ref))).length;
    const gitRefSupported = Boolean(snap?.git_ref_enabled || gitRefPeers > 0);
    const fl = FP ? FP.classify_federation_flags(configured, authExpired, cu(bridgeState, 32), totalCount | 0, onlineCount | 0, eligibleCount | 0, degradedPeers.length, peers.some(isPeerAuthError), cu(errText, 256), cu(lastError, 256)) : {};
    return {
      configured, bridgeState, reconnectAttempt, lastError, nextRetryAt,
      isBridgeConnecting: fl.is_connecting,
      snap, peers, totalCount, onlineCount, eligibleCount, degradedPeers, errText,
      hasAuthError: fl.has_auth_error,
      hasIneligibleOnline: fl.has_ineligible_online,
      hasOfflineOrDegraded: fl.has_offline_or_degraded,
      dualLaneEnabled, outcomesNegotiated, gitRefPeers, gitRefSupported,
      degraded: fl.degraded,
      needsCredRefresh: fl.needs_cred_refresh,
    };
  }

  const isBridgeLifecycleState = (state) => Boolean(FP && FP.is_bridge_lifecycle_state(cu(state, 32)));

  function formatBridgeStatusText(mesh) {
    if (mesh.bridgeState === 'connecting') return 'Comlink bridge is connecting…';
    if (mesh.bridgeState === 'reconnecting') {
      const parts = [
        mesh.reconnectAttempt > 0 ? `attempt ${mesh.reconnectAttempt}` : '',
        mesh.nextRetryAt ? `next retry ${mesh.nextRetryAt}` : '',
      ].filter(Boolean);
      return `Comlink bridge reconnecting${parts.length ? ` (${parts.join(', ')})` : ''}.`;
    }
    if (mesh.bridgeState === 'unavailable') return 'Comlink bridge unavailable.';
    return '';
  }

  const NOTICE_SLOT_ITEMS = [
    { key: 'connection', id: 'connection-banner' },
    { key: 'input', id: 'swarm-input-bar', fallbackId: 'swarm-blockers' },
    { key: 'failed', id: 'swarm-failed-bar' },
    { key: 'detached', id: 'swarm-detached-bar' },
    { key: 'lineage', id: 'swarm-lineage-bar' },
    { key: 'goal', id: 'sw-ov-goal-bar' },
    { key: 'caption', id: 'board-caption' },
  ];
  const boundNoticeControls = typeof WeakSet === 'function' ? new WeakSet() : null;

  function resolveNoticeEl(item) {
    return qs(item.id) || (item.fallbackId ? qs(item.fallbackId) : null);
  }

  function isNoticeWanted(el) {
    if (!el || el.isConnected === false) return false;
    if (el.hidden || (typeof el.getAttribute === 'function' && el.getAttribute('hidden') !== null)) return false;
    if (el.classList?.contains?.('hidden')) return false;
    if (el.id === 'board-caption' && !String(el.textContent || '').trim()) return false;
    return true;
  }

  function bindNoticeControls() {
    const revBtn = qs('btn-review-input');
    if (revBtn && boundNoticeControls && !boundNoticeControls.has(revBtn) && typeof revBtn.addEventListener === 'function') {
      boundNoticeControls.add(revBtn);
      revBtn.addEventListener('click', (e) => {
        e?.stopPropagation?.();
        const panel = qs('swarm-blockers-panel');
        setBlockersPanelOpen(Boolean(panel && panel.classList?.contains?.('hidden')), { focus: true, restoreFocus: false });
      });
    }
    const closeBtn = qs('btn-close-blockers-panel');
    if (closeBtn && boundNoticeControls && !boundNoticeControls.has(closeBtn) && typeof closeBtn.addEventListener === 'function') {
      boundNoticeControls.add(closeBtn);
      closeBtn.addEventListener('click', (e) => {
        e?.stopPropagation?.();
        setBlockersPanelOpen(false, { restoreFocus: true });
        const ib = qs('swarm-input-bar');
        if (ib && !ib.classList?.contains?.('hidden') && !ib.classList?.contains?.('notice-suppressed')) {
          qs('btn-review-input')?.focus?.();
        }
      });
    }
  }

  function setBlockersPanelOpen(open, opts = {}) {
    const { focus = true, restoreFocus = true } = opts;
    const panel = qs('swarm-blockers-panel');
    const region = qs('swarm-blockers');
    const hasBlockers = Boolean(region && !region.classList?.contains?.('hidden'));
    const want = Boolean(open && hasBlockers);
    if (!panel) {
      if (want && region) {
        region.scrollIntoView?.({ behavior: 'smooth', block: 'nearest' });
        if (focus) region.querySelector?.('input, button')?.focus?.();
      }
      return false;
    }
    const wasOpen = !panel.classList?.contains?.('hidden');
    if (want && !wasOpen) closeAllPopovers('swarm-blockers-panel');
    const hadFocusInside = Boolean(
      wasOpen && typeof document !== 'undefined' && document.activeElement
      && (panel === document.activeElement || panel.contains?.(document.activeElement))
    );
    panel.classList?.toggle?.('hidden', !want);
    const winnerKey = syncNoticeSlot();
    if (want && focus && winnerKey === 'input') {
      (region?.querySelector?.('input, button') || qs('btn-close-blockers-panel'))?.focus?.();
    } else if (!want && wasOpen && restoreFocus && hadFocusInside && winnerKey === 'input') {
      qs('btn-review-input')?.focus?.();
    }
    return want;
  }

  function applyNoticeSuppressed(el, suppress) {
    el.classList?.toggle?.('notice-suppressed', suppress);
    if (suppress) {
      if ('inert' in el) el.inert = true;
      el.setAttribute?.('aria-hidden', 'true');
    } else {
      if ('inert' in el) el.inert = false;
      if (el.getAttribute?.('aria-hidden') === 'true') el.removeAttribute?.('aria-hidden');
    }
  }

  function syncNoticeSlot() {
    bindNoticeControls();
    const slot = qs('swarm-notice-slot');
    let winner = null;
    for (let i = 0; i < NOTICE_SLOT_ITEMS.length; i += 1) {
      const item = NOTICE_SLOT_ITEMS[i];
      if (!winner && isNoticeWanted(resolveNoticeEl(item))) winner = item;
    }
    for (let i = 0; i < NOTICE_SLOT_ITEMS.length; i += 1) {
      const item = NOTICE_SLOT_ITEMS[i];
      const el = resolveNoticeEl(item);
      if (!el) continue;
      const wanted = isNoticeWanted(el);
      const suppress = Boolean(wanted && winner && winner.key !== item.key);
      applyNoticeSuppressed(el, suppress);
      if (wanted && winner && winner.key === item.key) el.setAttribute?.('data-notice-winner', '1');
      else el.removeAttribute?.('data-notice-winner');
    }
    const slotWinner = winner && winner.key !== 'connection' ? winner.key : '';
    const bPanel = qs('swarm-blockers-panel');
    const bBtn = qs('btn-review-input');
    const bRegion = qs('swarm-blockers');
    const bHas = Boolean(bRegion && !bRegion.classList?.contains?.('hidden'));
    if (bPanel && !bHas && !bPanel.classList?.contains?.('hidden')) bPanel.classList.add('hidden');
    const bOpen = Boolean(bPanel && bHas && !bPanel.classList?.contains?.('hidden'));
    const bSuppress = Boolean(bOpen && slotWinner !== 'input');
    const bVisible = Boolean(bOpen && !bSuppress);
    if (bPanel) applyNoticeSuppressed(bPanel, bSuppress);
    if (bBtn) {
      bBtn.setAttribute?.('aria-expanded', String(bVisible));
      bBtn.textContent = bVisible ? 'Hide' : (bBtn.dataset?.closedLabel || 'Review');
    }
    if (slot) {
      if (slotWinner) {
        slot.setAttribute?.('data-notice-active', slotWinner);
        slot.removeAttribute?.('data-notice-empty');
        slot.classList?.remove?.('hidden');
      } else {
        slot.removeAttribute?.('data-notice-active');
        slot.setAttribute?.('data-notice-empty', '1');
        slot.classList?.add?.('hidden');
      }
      const goalExp = qs('sw-ov-goal-expanded');
      const expanded = Boolean(slotWinner === 'goal' && goalExp && !goalExp.classList?.contains?.('hidden'));
      if (expanded) slot.setAttribute?.('data-notice-expanded', '1');
      else slot.removeAttribute?.('data-notice-expanded');
      if (bVisible || expanded) slot.setAttribute?.('data-notice-overlay', '1');
      else slot.removeAttribute?.('data-notice-overlay');
    }
    return winner ? winner.key : '';
  }

  function syncConnectionBanner() {
    const banner = qs('connection-banner');
    const text = qs('connection-banner-text');
    const refreshBtn = qs('btn-refresh-creds');
    const retryBtn = qs('btn-retry-connection');
    if (!banner || !text) {
      syncNoticeSlot();
      return;
    }

    const { authExpired, outageMessage } = getHealthSlice();

    if (authExpired) {
      const msg = 'Session credentials expired. Refresh credentials to resume live updates.';
      banner.className = 'inline-banner err callout callout-err';
      text.textContent = msg;
      text.title = msg;
      refreshBtn?.classList.remove('hidden');
      retryBtn?.classList.add('hidden');
      banner.classList.remove('hidden');
      syncNoticeSlot();
      return;
    }
    if (outageMessage) {
      banner.className = 'inline-banner err callout callout-err';
      text.textContent = outageMessage;
      text.title = outageMessage;
      refreshBtn?.classList.toggle('hidden', !isCredentialErrorText(outageMessage));
      retryBtn?.classList.remove('hidden');
      banner.classList.remove('hidden');
      syncNoticeSlot();
      return;
    }
    refreshBtn?.classList.add('hidden');
    retryBtn?.classList.add('hidden');
    text.title = '';
    banner.className = 'inline-banner err callout callout-err hidden';
    syncNoticeSlot();
  }

  function setAuthExpired(expired) {
    const next = Boolean(expired);
    if (N.store && N.actions?.authExpiredSet) {
      N.store.dispatch(N.actions.authExpiredSet(next));
      return;
    }
    const changed = next !== fallbackStatus.authExpired;
    fallbackStatus.authExpired = next;
    if (next || changed) {
      updateFreshnessUI();
      renderFederationMesh();
      syncConnectionBanner();
    }
  }

  function setOutage(msg) {
    const clean = msg ? redactPaths(msg) : '';
    if (N.store && N.actions?.outageSet) {
      N.store.dispatch(N.actions.outageSet(clean));
      return;
    }
    fallbackStatus.outageMessage = clean;
    syncConnectionBanner();
  }

  function renderFederationMesh() {
    const mesh = computeFederationSummary();
    const badge = qs('freshness-mesh-badge');
    const popover = qs('freshness-popover');
    const section = qs('freshness-mesh-section');
    const summaryEl = qs('freshness-mesh-summary');
    const peersEl = qs('freshness-mesh-peers');
    const popCredBtn = qs('btn-popover-refresh-creds');

    popCredBtn?.classList.toggle('hidden', !mesh.needsCredRefresh);

    const meshPolicy = effectiveMeshPlacementPolicy(getMeshPlacementPolicy());

    if (!mesh.configured) {
      if (badge) {
        badge.className = 'mesh-badge tnum hidden';
        badge.textContent = '';
        badge.removeAttribute('title');
      }
      if (section) section.classList.add('hidden');
      if (popover) popover.classList.remove('has-mesh');
      if (summaryEl) clearHtml(summaryEl);
      if (peersEl) clearHtml(peersEl);
      return;
    }

    ensureMeshPrefsLoaded();

    const hasBridgeState = isBridgeLifecycleState(mesh.bridgeState);
    const isErr = mesh.hasAuthError || mesh.bridgeState === 'unavailable' || (mesh.totalCount > 0 && mesh.onlineCount === 0);
    const isWarn = mesh.degraded || mesh.isBridgeConnecting;
    const badgeTone = isErr ? 'is-err' : (isWarn ? 'is-warn' : 'is-ok');
    if (badge) {
      if (mesh.bridgeState === 'connecting') {
        badge.textContent = 'Mesh connecting…';
      } else if (mesh.bridgeState === 'reconnecting') {
        badge.textContent = mesh.reconnectAttempt > 0 ? `Mesh reconnecting #${mesh.reconnectAttempt}` : 'Mesh reconnecting';
      } else if (mesh.bridgeState === 'unavailable') {
        badge.textContent = 'Mesh unavailable';
      } else {
        badge.textContent = mesh.totalCount > 0
          ? `Mesh ${mesh.eligibleCount}/${mesh.totalCount}`
          : (mesh.hasAuthError ? 'Mesh auth' : 'Mesh 0/0');
      }
      badge.className = `mesh-badge tnum ${badgeTone}`;
      if (hasBridgeState) {
        const detail = [
          mesh.reconnectAttempt > 0 ? `attempt=${mesh.reconnectAttempt}` : '',
          mesh.lastError ? redactPaths(mesh.lastError) : '',
          mesh.nextRetryAt ? `next_retry_at=${mesh.nextRetryAt}` : '',
        ].filter(Boolean).join(' · ');
        badge.title = `Comlink v2 bridge ${mesh.bridgeState}${detail ? ` (${detail})` : ''} · policy=${meshPolicy}`;
      } else {
        badge.title = `Comlink v2 mesh: ${mesh.eligibleCount}/${mesh.totalCount} eligible (${mesh.onlineCount} online)${mesh.dualLaneEnabled ? ' · dual_lane' : ''}${mesh.gitRefSupported ? ' · git_ref' : ''} · policy=${meshPolicy}`;
      }
    }

    if (section) section.classList.remove('hidden');
    if (popover) popover.classList.add('has-mesh');

    if (summaryEl) {
      if (!boundMeshEls?.has(summaryEl) && typeof summaryEl.addEventListener === 'function') {
        boundMeshEls?.add(summaryEl);
        summaryEl.addEventListener('toggle', (e) => {
          const det = e?.target;
          if (det && (det.classList?.contains?.('mesh-proto-details') || det.tagName?.toLowerCase?.() === 'details')) {
            meshProtoOpen = Boolean(det.open);
          }
        }, true);
        summaryEl.addEventListener('click', (e) => {
          const sum = typeof e?.target?.closest === 'function' ? e.target.closest('.mesh-proto-summary') : null;
          if (sum || e?.target?.classList?.contains?.('mesh-proto-summary')) {
            e.stopPropagation?.();
          }
        });
      }
      const existingProto = typeof summaryEl.querySelector === 'function'
        ? summaryEl.querySelector('.mesh-proto-details')
        : null;
      if (existingProto && typeof existingProto.open === 'boolean') {
        meshProtoOpen = existingProto.open;
      }
      const selfHost = String(mesh.snap?.host_label || '').trim()
        || (mesh.snap?.self_number ? compactPeerId(mesh.snap.self_number) : '');
      const dotTone = isErr ? 'err' : (isWarn ? 'warn' : 'ok');
      const gitRefLabel = mesh.totalCount > 0
        ? (mesh.gitRefPeers === mesh.totalCount ? 'on' : (mesh.gitRefPeers > 0 ? `${mesh.gitRefPeers}/${mesh.totalCount}` : 'off'))
        : (mesh.gitRefSupported ? 'on' : 'off');
      const dualLaneLabel = mesh.dualLaneEnabled ? 'on' : 'off';
      let remoteFree = 0;
      let remoteMax = 0;
      for (const p of mesh.peers) {
        if (!p) continue;
        remoteFree += Number(p.free_slots ?? 0);
        remoteMax += Number(p.max_local_workers || 0);
      }
      const remoteBusy = Math.max(0, remoteMax - remoteFree);
      const localMax = Number(mesh.snap?.local_max_workers || 0);
      const localActive = Number(mesh.snap?.local_active_workers || 0);
      const localFree = mesh.snap?.local_free_slots !== undefined && mesh.snap?.local_free_slots !== null
        ? Number(mesh.snap.local_free_slots)
        : Math.max(0, localMax - localActive);
      const capParts = [
        remoteMax > 0 ? `${remoteFree}/${remoteMax} remote free${remoteBusy > 0 ? ` (${remoteBusy} busy)` : ''}` : '',
        localMax > 0 ? `local ${localFree}/${localMax} free${localActive > 0 ? ` (${localActive} busy)` : ''}` : '',
      ].filter(Boolean);
      const protoParts = [
        `git_ref:${gitRefLabel}`,
        `dual_lane:${dualLaneLabel}`,
        mesh.outcomesNegotiated ? 'v1' : '',
      ].filter(Boolean);
      const MESH_POLICY_DESC = {
        auto_resource: 'Balances work across local and healthy mesh peers automatically.',
        prefer_mesh: 'Prefers eligible mesh peers; falls back to local when unavailable.',
        local_only: 'Runs all tasks locally on this host; never places work on mesh peers.',
        mesh_only: 'Places work only on eligible mesh peers; never falls back to local.',
      };
      const policyButtons = [
        ['auto_resource', 'Auto'],
        ['prefer_mesh', 'Mesh'],
        ['local_only', 'Local'],
        ['mesh_only', 'Mesh only'],
      ].map(([val, lbl]) => {
        const active = meshPolicy === val;
        return `<button type="button" class="mesh-pol-btn${active ? ' active' : ''}" data-pref-mesh-policy="${val}" aria-pressed="${active ? 'true' : 'false'}" title="Placement policy: ${val}">${lbl}</button>`;
      }).join('');
      const summaryTitleHtml = hasBridgeState
        ? `Mesh <strong class="tnum">${esc(mesh.bridgeState)}${mesh.bridgeState === 'connecting' ? '…' : ''}</strong>${mesh.totalCount > 0 ? ` <span class="muted-text">(${esc(mesh.eligibleCount)}/${esc(mesh.totalCount)} eligible)</span>` : ''}`
        : `Mesh <strong class="tnum">${esc(mesh.eligibleCount)}/${esc(mesh.totalCount)}</strong> <span class="muted-text">(${esc(mesh.onlineCount)} online)</span>`;
      const nextSummaryHtml = `
        <div class="mesh-summary-head">
          <span class="mesh-summary-title">
            <span class="status-dot ${dotTone}" aria-hidden="true"></span>
            <span>${summaryTitleHtml}</span>
          </span>
          ${selfHost ? `<span class="mesh-self-tag mono" title="${esc(mesh.snap?.self_number || selfHost)}">self: ${esc(selfHost)}</span>` : ''}
        </div>
        ${capParts.length ? `<div class="mesh-summary-caps mesh-cap-line mono tnum">${esc(capParts.join(' · '))}</div>` : ''}
        <div class="mesh-policy-seg" role="group" aria-label="Mesh placement policy" data-mesh-policy-row>${policyButtons}</div>
        <div class="mesh-policy-desc">${esc(MESH_POLICY_DESC[meshPolicy] || '')}</div>
        <details class="mesh-proto-details"${meshProtoOpen ? ' open' : ''}>
          <summary class="mesh-proto-summary">Protocol details</summary>
          <div class="mesh-proto-line mono">${esc(protoParts.join(' · '))}</div>
        </details>
      `;
      setHtmlIfChanged(summaryEl, nextSummaryHtml);
      bindMeshPolicyControls(summaryEl);
    }

    if (peersEl) {
      bindMeshPeersToggle(peersEl);
      if (popover && popover.classList.contains('hidden')) {
        if (!uiDomKeyCache || uiDomKeyCache.has(peersEl)) clearHtml(peersEl);
      } else {
      const progressStyle = getProgressStyle();
      const sortedPeers = [...mesh.peers].sort((a, b) => {
        const aDown = (!isPeerOnline(a) || isPeerAuthError(a)) ? 1 : 0;
        const bDown = (!isPeerOnline(b) || isPeerAuthError(b)) ? 1 : 0;
        if (aDown !== bDown) return bDown - aDown;
        const aBusy = Math.max(0, Number(a?.max_local_workers || 0) - Number(a?.free_slots ?? 0));
        const bBusy = Math.max(0, Number(b?.max_local_workers || 0) - Number(b?.free_slots ?? 0));
        if (aBusy !== bBusy) return bBusy - aBusy;
        return (Number(a?.rtt_ms || 0) || 9999) - (Number(b?.rtt_ms || 0) || 9999);
      });
      const nextPeersHtml = !sortedPeers.length
        ? `<div class="muted-text">${esc(hasBridgeState ? formatBridgeStatusText(mesh) : 'No federation peers configured in directory yet.')}</div>`
        : sortedPeers.map((p) => {
          const online = isPeerOnline(p);
          const peerAuthErr = isPeerAuthError(p);
          const peerDegraded = isPeerDegraded(p);
          const isDown = !online || peerAuthErr || String(p.state || '').toLowerCase() === 'closed';
          const { hostLabel, shortId, primary } = formatPeerDisplayName(p);
          const role = String(p.role_hint || 'general').trim();
          const freeSlots = Number(p.free_slots ?? 0);
          const maxWorkers = Number(p.max_local_workers || 0);
          const busySlots = maxWorkers > 0 ? Math.max(0, maxWorkers - freeSlots) : Number(p.active_workers || p.inbound_active || 0);
          const slotsLabel = isDown
            ? (String(p.state || 'offline').replace(/_/g, ' ').trim() || 'offline')
            : (maxWorkers > 0
              ? (busySlots > 0 ? `${freeSlots}/${maxWorkers} free · ${busySlots} busy` : `${freeSlots}/${maxWorkers} free`)
              : `${freeSlots} free`);
          const rttMs = Number(p.rtt_ms || 0);
          const rttLabel = rttMs > 0 ? `${rttMs}ms RTT` : 'RTT —';
          const cpuCores = Number(p.cpu_cores ?? p.capacity?.cpu_cores ?? 0);
          const cpuIdleRaw = p.cpu_idle_pct ?? p.capacity?.cpu_idle_pct;
          const memAvail = Number(p.mem_avail_bytes ?? p.capacity?.mem_avail_bytes ?? 0);
          const hasGitRef = Boolean(p.supports_git_ref_remote || p.git_ref);
          const dualLaneActive = Boolean(p.dual_lane_active);
          const dualLaneReady = Boolean(!dualLaneActive && (p.dual_lane_ready || (p.dual_lane_local && p.dual_lane_peer) || p.dual_lane_peer));
          const ineligibleReason = String(p.ineligible_reason || '').trim();
          const stateReason = String(p.ineligible_reason || p.state || 'offline').replace(/_/g, ' ').trim();
          const rightTone = isDown
            ? 'tone-err'
            : (peerDegraded ? 'tone-warn' : (rttMs > 60 ? 'tone-warn' : (rttMs > 35 ? 'tone-info' : 'tone-ok')));
          const rightText = (!isDown && !peerDegraded) ? rttLabel : (stateReason || 'offline');
          const rowTone = isDown
            ? 'is-auth-err'
            : (peerDegraded ? 'is-degraded' : (busySlots > 0 ? 'is-busy' : 'is-idle'));
          const peerKey = String(p.peer_number || shortId || primary);
          const isExpanded = expandedMeshPeers.has(peerKey);
          const compactRightText = (!isDown && !peerDegraded)
            ? (maxWorkers > 0 ? `${freeSlots}/${maxWorkers}` : `${freeSlots} free`)
            : (stateReason || 'offline');
          const rowClass = `mesh-peer-row is-crown-card ${rowTone}${isExpanded ? ' is-expanded' : ''}`;
          const titleParts = [
            hostLabel ? `Host: ${hostLabel}` : '',
            shortId ? `ID: ${shortId}` : '',
            p.peer_number ? `Peer: ${p.peer_number}` : '',
            `State: ${p.state || (online ? 'online' : 'offline')}`,
            `Role: ${role}`,
            hasGitRef ? 'git_ref: on' : 'git_ref: off',
            dualLaneActive ? 'dual_lane: active' : (dualLaneReady ? 'dual_lane: ready' : ''),
            ineligibleReason ? `Reason: ${ineligibleReason}` : '',
            p.profile_bio ? `Bio: ${p.profile_bio}` : '',
          ].filter(Boolean);
          const specParts = [
            cpuCores > 0 ? `${cpuCores}c` : '',
            (cpuIdleRaw !== undefined && cpuIdleRaw !== null && (cpuCores > 0 || online)) ? `${Number(cpuIdleRaw)}%` : '',
            memAvail > 0 ? formatBytesCompact(memAvail) : '',
          ].filter(Boolean);
          const specText = specParts.length ? specParts.join(' · ') : role;
          const totalTicks = 16;
          const litTicks = isDown
            ? totalTicks
            : (maxWorkers > 0 && busySlots > 0
              ? Math.max(1, Math.min(totalTicks, Math.round((busySlots / maxWorkers) * totalTicks)))
              : 0);
          const pipCls = isDown ? 'is-down' : (peerDegraded ? 'is-warn' : 'is-busy');
          const heatPct = isDown
            ? 100
            : (maxWorkers > 0 && busySlots > 0
              ? Math.min(100, Math.max(12, Math.round((busySlots / maxWorkers) * 100 * 2.2)))
              : 0);
          const pipStyleCls = progressStyle === 'equalizer' ? ' ms-eq-1' : '';
          let crownHtml = '';
          for (let i = 0; i < totalTicks; i++) {
            const lit = i < litTicks;
            const chgCls = (progressStyle === 'charge' && lit) ? ' ms-chg' : '';
            crownHtml += `<span class="mesh-slot-pip${pipStyleCls}${lit ? ` ${pipCls}` : ''}${chgCls}"></span>`;
          }
          return `
            <div class="${rowClass}" data-peer-key="${esc(peerKey)}" title="${esc(titleParts.join(' · '))}">
              <div class="mesh-slot-crown" data-progress-style="${esc(progressStyle)}" aria-hidden="true">${crownHtml}</div>
              <div class="mesh-card-body">
                ${heatPct > 0 ? `<div class="mesh-heat-wash" style="width:${heatPct}%;" aria-hidden="true"></div>` : ''}
                <span class="mesh-card-edge" aria-hidden="true"></span>
                <div class="mesh-peer-top" role="button" tabindex="0" aria-expanded="${isExpanded ? 'true' : 'false'}" data-mesh-peer-toggle="${esc(peerKey)}">
                  <span class="mesh-peer-name">
                    <span class="mesh-peer-label">${esc(primary)}</span>
                  </span>
                  <span class="mesh-peer-summary-right">
                    <span class="mesh-peer-summary-slots ${rightTone} mono tnum">${esc(compactRightText)}</span>
                    <span class="mesh-peer-state ${rightTone} mono tnum">${esc(rightText)}</span>
                    <span class="mesh-peer-chev" aria-hidden="true">▾</span>
                  </span>
                </div>
                <div class="mesh-peer-meta mono tnum">
                  <span class="mesh-peer-slots">${esc(slotsLabel)}</span>
                  <span class="mesh-peer-spec">${esc(specText)}</span>
                </div>
                ${ineligibleReason ? `<div class="mesh-peer-inelig mono">ineligible: ${esc(ineligibleReason)}</div>` : ''}
              </div>
            </div>
          `;
        }).join('');
      const activeEl = typeof document !== 'undefined' ? document.activeElement : null;
      const activePeerKey = (activeEl && typeof peersEl.contains === 'function' && peersEl.contains(activeEl))
        ? (activeEl.dataset?.meshPeerToggle || activeEl.getAttribute?.('data-mesh-peer-toggle') || '')
        : '';
      const peersChanged = setHtmlIfChanged(peersEl, nextPeersHtml);
      if (peersChanged && activePeerKey && typeof peersEl.querySelectorAll === 'function') {
        const toggles = peersEl.querySelectorAll('[data-mesh-peer-toggle]');
        for (let i = 0; i < toggles.length; i += 1) {
          const t = toggles[i];
          if ((t.dataset?.meshPeerToggle || t.getAttribute?.('data-mesh-peer-toggle')) === activePeerKey) {
            t.focus?.();
            break;
          }
        }
      }
      }
    }

    if (popover && !popover.classList.contains('hidden')) {
      requestAnimationFrame(() => clampPopover(popover));
    }
  }

  function updateFreshnessUI() {
    const btn = qs('freshness-btn');
    const dot = qs('freshness-dot');
    const lbl = qs('freshness-label');
    if (!btn || !dot || !lbl || (!N.store && !N.state)) return;

    const health = getHealthSlice();
    const mesh = computeFederationSummary();
    const meshSuffix = mesh.configured
      ? (isBridgeLifecycleState(mesh.bridgeState)
        ? ` · Mesh ${mesh.bridgeState}`
        : ` · Mesh ${mesh.eligibleCount}/${mesh.totalCount} eligible (${mesh.onlineCount} online)`)
      : '';

    if (health.authExpired) {
      btn.className = 'freshness-btn is-err';
      dot.className = 'status-dot err';
      lbl.textContent = 'Session expired';
      btn.title = `Click to view status or refresh credentials${meshSuffix}`;
      return;
    }
    if (health.consecutiveErrors >= 2) {
      btn.className = 'freshness-btn is-err';
      dot.className = 'status-dot err';
      lbl.textContent = 'Reconnecting…';
      btn.title = `Sidecar unreachable — click to retry${meshSuffix}`;
      return;
    }
    if (health.consecutiveErrors === 1) {
      btn.className = 'freshness-btn is-warn';
      dot.className = 'status-dot warn';
      lbl.textContent = 'Reconnecting…';
      btn.title = `Transient sync retry in progress${meshSuffix}`;
      return;
    }
    if (health.data && !health.data.ls_connected) {
      btn.className = 'freshness-btn is-warn';
      dot.className = 'status-dot warn';
      lbl.textContent = 'LS offline';
      btn.title = `Language Server unavailable — showing last-known state${meshSuffix}`;
      return;
    }
    if (health.lastSyncAt) {
      btn.className = (mesh.hasAuthError || mesh.bridgeState === 'unavailable')
        ? 'freshness-btn is-err'
        : ((mesh.degraded || mesh.isBridgeConnecting) ? 'freshness-btn is-warn' : 'freshness-btn is-ok');
      dot.className = 'status-dot ok';
      lbl.textContent = health.streamMode === 'sse' ? 'Live' : N.fmt.formatRelativeAge(health.lastSyncAt);
      btn.title = (health.streamMode === 'sse'
        ? 'Connected via live stream — click for status or sync'
        : `Updated ${N.fmt.formatRelativeAge(health.lastSyncAt)} — click to sync`) + meshSuffix;
      return;
    }
    btn.className = mesh.hasAuthError
      ? 'freshness-btn is-err'
      : (mesh.degraded ? 'freshness-btn is-warn' : 'freshness-btn');
    dot.className = 'status-dot muted';
    lbl.textContent = 'Connecting…';
    btn.title = `Connecting to Nectere sidecar${meshSuffix}`;
  }

  const RIGHT_RAIL_PANES = [
    'sw-inspector-panel',
    'plan-detail',
    'sw-decision-cards',
    'swarm-details-drawer',
    'swarm-telemetry-drawer',
  ];

  function hasOpenRightRail() {
    for (let i = 0; i < RIGHT_RAIL_PANES.length; i += 1) {
      const el = qs(RIGHT_RAIL_PANES[i]);
      if (el && !el.classList.contains('hidden')) return true;
    }
    return false;
  }

  function syncRightRail() {
    const anyOpen = hasOpenRightRail();
    qs('sw-right-rail')?.classList.toggle('hidden', !anyOpen);
    const split = qs('sw-workspace-split');
    if (split) {
      split.classList.toggle('has-rail', anyOpen);
      split.classList.toggle('has-inspector', anyOpen);
    }
    const isOpen = (id) => {
      const el = qs(id);
      return Boolean(el && !el.classList.contains('hidden'));
    };
    const planBtn = qs('btn-swarm-plan');
    if (planBtn) {
      planBtn.classList.toggle('active', !anyOpen);
      planBtn.setAttribute('aria-pressed', String(!anyOpen));
    }
    qs('btn-swarm-team')?.setAttribute('aria-expanded', String(isOpen('plan-detail')));
    qs('sw-decision-cards-toggle')?.setAttribute('aria-expanded', String(isOpen('sw-decision-cards')));
    qs('menu-swarm-telemetry')?.setAttribute('aria-expanded', String(isOpen('swarm-telemetry-drawer')));
  }

  function openRightRail(paneId) {
    for (let i = 0; i < RIGHT_RAIL_PANES.length; i += 1) {
      const id = RIGHT_RAIL_PANES[i];
      if (id === paneId) continue;
      const el = qs(id);
      if (el && !el.classList.contains('hidden')) {
        el.classList.add('hidden');
        N.swarm?.onRailPaneClosed?.(id);
      }
    }
    if (paneId) qs(paneId)?.classList.remove('hidden');
    syncRightRail();
    syncSheetBodyPadding();
  }

  function closeRightRail(exceptPaneId = null) {
    for (let i = 0; i < RIGHT_RAIL_PANES.length; i += 1) {
      const id = RIGHT_RAIL_PANES[i];
      if (id === exceptPaneId) continue;
      const el = qs(id);
      if (el && !el.classList.contains('hidden')) {
        el.classList.add('hidden');
        N.swarm?.onRailPaneClosed?.(id);
      }
    }
    syncRightRail();
    syncSheetBodyPadding();
  }

  function syncSheetBodyPadding() {
    const app = document.querySelector('.app');
    if (!app) return;
    const swOpen = hasOpenRightRail();
    const isNarrow = window.innerWidth < 900;
    app.classList.toggle('has-sheet', Boolean(isNarrow && swOpen));
  }

  const popoverClampDx = typeof WeakMap !== 'undefined' ? new WeakMap() : null;

  function resetPopoverClamp(panel) {
    if (!panel || !popoverClampDx?.has(panel)) return;
    popoverClampDx.delete(panel);
    if (panel.style) panel.style.transform = '';
  }

  function clampPopover(panel) {
    if (!panel || panel.classList.contains('hidden')) return;
    const rawTf = panel.style?.transform || '';
    const prevDx = rawTf ? (popoverClampDx?.get(panel) || 0) : 0;
    const rect = panel.getBoundingClientRect();
    const pad = 10;
    const vw = window.innerWidth;
    const baseLeft = rect.left - prevDx;
    const baseRight = rect.right - prevDx;
    let dx = 0;
    if (baseRight > vw - pad) dx = (vw - pad) - baseRight;
    if (baseLeft + dx < pad) dx = pad - baseLeft;
    const nextDx = Math.round(dx);
    if (nextDx === prevDx && (nextDx === 0 ? !rawTf : true)) return;
    if (nextDx !== 0) {
      popoverClampDx?.set(panel, nextDx);
      panel.style.transform = `translateX(${nextDx}px)`;
    } else {
      popoverClampDx?.delete(panel);
      panel.style.transform = '';
    }
  }

  const GRAPH_KEY_ROWS = [
    ['Crown', 'Lifecycle. In review it splits into one segment per reviewer and lights as each one signs.', 110, -10],
    ['Task and state', 'What the task does, then where it stands.', -11, 27],
    ['Model', 'Point at the card for version, thinking level and tokens.', 231, 27],
    ['Worker and host', 'Who has it and where it runs. If nobody has it, the reason.', -11, 59],
    ['Meter', 'Execution progress. It moves without a number when there is no estimate.', 231, 80],
    ['Elapsed', 'Time spent on this attempt.', 34, 124],
    ['Attempt and reviews', 'g2 is the second attempt. The shield counts reviews signed.', 174, 124],
  ];

  function buildKeySampleNode() {
    const badge = N.fmt?.resolveModelBadge?.({ model_label: 'Gemini 2.5 Pro (High)' }, N.state?.models)
      || { symbol: 'Pr', tone: 'pro', provider: 'gemini', family: 'Gemini', version: '2.5', short: 'Pro', effort: 'high' };
    return {
      key: 'task:key-sample',
      id: 'key-sample',
      kind: 'task',
      shape: 'rect',
      dense: true,
      title: 'Verify rollout',
      status: 'reported',
      bucket: 'review',
      activityText: 'In review',
      modelBadge: badge,
      assigneeLabel: '@builder',
      hostTag: 'heavy-2',
      hostFull: 'heavy-2',
      durationLabel: '3m 42s',
      genLabel: 'g2',
      isRetry: true,
      witnessPips: [{ name: 'v-1', state: 'approve' }, { name: 'v-2', state: 'pending' }],
      progress: 100,
    };
  }

  function renderGraphKeyPopover(panelArg) {
    const panel = panelArg || qs('graph-key-popover');
    if (!panel) return;
    clearHtml(panel);

    const head = document.createElement('div');
    head.className = 'key-head';
    const title = document.createElement('h3');
    title.id = 'graph-key-title';
    title.className = 'key-title';
    title.textContent = 'How to read a task';
    const closeBtn = document.createElement('button');
    closeBtn.id = 'btn-graph-key-close';
    closeBtn.type = 'button';
    closeBtn.className = 'btn-ghost btn-icon';
    closeBtn.setAttribute('aria-label', 'Close key');
    closeBtn.textContent = '✕';
    closeBtn.addEventListener('click', (e) => {
      e?.stopPropagation?.();
      closeAllPopovers();
      qs('btn-graph-key')?.focus?.();
    });
    head.appendChild(title);
    head.appendChild(closeBtn);
    panel.appendChild(head);

    const body = document.createElement('div');
    body.className = 'key-body';

    const cardWrap = document.createElement('div');
    cardWrap.className = 'key-card';
    const svg = typeof document.createElementNS === 'function'
      ? document.createElementNS('http://www.w3.org/2000/svg', 'svg')
      : document.createElement('svg');
    svg.setAttribute('class', 'dag-svg key-svg');
    svg.setAttribute('viewBox', '0 0 220 114');
    svg.setAttribute('width', '220');
    svg.setAttribute('height', '114');
    svg.setAttribute('aria-hidden', 'true');
    if (typeof N.graph?.createNodeElement === 'function' && typeof N.graph?.patchNodeElement === 'function') {
      const sample = buildKeySampleNode();
      const cardEl = N.graph.createNodeElement(sample, { x: 0, y: 0, w: 220, h: 114 }, 'key', null);
      if (cardEl) {
        const style = N.ui?.getProgressStyle?.() || 'breakout';
        N.graph.patchNodeElement(sample, cardEl, style, false, null, new Map(), {});
        cardEl.removeAttribute?.('tabindex');
        svg.appendChild(cardEl);
      }
    }
    cardWrap.appendChild(svg);

    for (let i = 0; i < GRAPH_KEY_ROWS.length; i += 1) {
      const [label, , x, y] = GRAPH_KEY_ROWS[i];
      const pin = document.createElement('span');
      pin.className = 'key-pin';
      if (pin.style) {
        pin.style.left = `${x}px`;
        pin.style.top = `${y}px`;
      }
      pin.setAttribute('aria-hidden', 'true');
      pin.title = label;
      pin.textContent = String(i + 1);
      cardWrap.appendChild(pin);
    }
    body.appendChild(cardWrap);

    const list = document.createElement('ol');
    list.className = 'key-list';
    for (let i = 0; i < GRAPH_KEY_ROWS.length; i += 1) {
      const [label, desc] = GRAPH_KEY_ROWS[i];
      const li = document.createElement('li');
      const num = document.createElement('span');
      num.className = 'key-num';
      num.setAttribute('aria-hidden', 'true');
      num.textContent = String(i + 1);
      const textWrap = document.createElement('div');
      textWrap.className = 'key-row-text';
      const strong = document.createElement('strong');
      strong.className = 'key-label';
      strong.textContent = `${label}: `;
      const span = document.createElement('span');
      span.className = 'key-desc';
      span.textContent = desc;
      textWrap.appendChild(strong);
      textWrap.appendChild(span);
      li.appendChild(num);
      li.appendChild(textWrap);
      list.appendChild(li);
    }
    body.appendChild(list);
    panel.appendChild(body);
  }

  const staticPopovers = [
    { btn: 'freshness-btn', panel: 'freshness-popover' },
    { btn: 'btn-swarm-switcher', panel: 'swarm-switcher-popover' },
    { btn: 'btn-swarm-more', panel: 'swarm-more-menu' },
    { btn: 'btn-global-settings', panel: 'global-settings-popover' },
    { btn: 'btn-sw-tokens', panel: 'sw-tokens-popover' },
    { btn: 'btn-graph-key', panel: 'graph-key-popover' },
  ];

  const isElOpen = (el) => Boolean(el && !el.classList?.contains?.('hidden'));
  const isUnSuppressedOpen = (el) => Boolean(isElOpen(el) && !el.classList?.contains?.('notice-suppressed'));

  function hasOpenPopover() {
    for (const p of staticPopovers) {
      if (isElOpen(qs(p.panel))) return true;
    }
    if (isElOpen(qs('swarm-peers-drawer'))) return true;
    if (isElOpen(qs('all-swarms-inbox'))) return true;
    if (isUnSuppressedOpen(qs('swarm-blockers-panel'))) return true;
    if (isUnSuppressedOpen(qs('sw-ov-goal-bar')) && isElOpen(qs('sw-ov-goal-expanded'))) return true;
    return Boolean(document.querySelector?.('.legend-popover:not(.hidden), .details-popover[open]'));
  }

  function clearPopoverContent(panelId) {
    if (panelId === 'freshness-popover') {
      clearHtml(qs('freshness-mesh-peers'));
    } else if (panelId === 'swarm-switcher-popover') {
      if (N.swarm?.clearSwitcherDom) N.swarm.clearSwitcherDom();
      else clearHtml(qs('swarm-switcher-list'));
    } else if (panelId === 'sw-tokens-popover') {
      clearHtml(qs('sw-tokens-popover'));
    } else if (panelId === 'graph-key-popover') {
      clearHtml(qs('graph-key-popover'));
    }
  }

  function closeAllPopovers(exceptPanelId = null) {
    N.picker?.close?.(false);
    for (const p of staticPopovers) {
      if (p.panel === exceptPanelId) continue;
      const panel = qs(p.panel);
      const wasOpen = Boolean(panel && !panel.classList.contains('hidden'));
      const hadFocusInside = Boolean(
        wasOpen && typeof document !== 'undefined' && document.activeElement
        && (panel === document.activeElement || panel.contains?.(document.activeElement))
      );
      panel?.classList.add('hidden');
      qs(p.btn)?.setAttribute('aria-expanded', 'false');
      if (wasOpen) {
        resetPopoverClamp(panel);
        clearPopoverContent(p.panel);
        if (hadFocusInside) qs(p.btn)?.focus?.();
      }
    }
    if (exceptPanelId !== 'swarm-peers-drawer') {
      N.swarm?.closeWorkspacePeersDrawer?.();
    }
    if (exceptPanelId !== 'all-swarms-inbox') {
      if (typeof N.inbox?.close === 'function') {
        N.inbox.close();
      } else {
        qs('all-swarms-inbox')?.classList.add('hidden');
        qs('btn-inbox-toggle')?.setAttribute('aria-expanded', 'false');
      }
    }
    if (exceptPanelId !== 'swarm-blockers-panel' && isUnSuppressedOpen(qs('swarm-blockers-panel'))) {
      setBlockersPanelOpen(false, { restoreFocus: true });
    }
    if (exceptPanelId !== 'sw-ov-goal-expanded' && isUnSuppressedOpen(qs('sw-ov-goal-bar')) && isElOpen(qs('sw-ov-goal-expanded'))) {
      const gExp = qs('sw-ov-goal-expanded');
      const gBtn = qs('sw-ov-goal');
      const hadGFocus = Boolean(typeof document !== 'undefined' && document.activeElement && (gExp === document.activeElement || gExp.contains?.(document.activeElement)));
      if (typeof N.swarm?.closeGoalExpanded === 'function') {
        N.swarm.closeGoalExpanded();
      } else {
        gExp.classList.add('hidden');
        gBtn?.setAttribute?.('aria-expanded', 'false');
        syncNoticeSlot();
      }
      if (hadGFocus) gBtn?.focus?.();
    }
    document.querySelectorAll('.legend-popover').forEach((el) => {
      if (el.id !== exceptPanelId) el.classList.add('hidden');
    });
    document.querySelectorAll('.details-popover[open]').forEach((el) => {
      if (el.id !== exceptPanelId) el.open = false;
    });
  }

  function bindPopovers(onBeforeOpen) {
    bindNoticeControls();
    for (const p of staticPopovers) {
      qs(p.btn)?.addEventListener('click', (e) => {
        e.stopPropagation();
        const panel = qs(p.panel);
        if (!panel) return;
        const willOpen = panel.classList.contains('hidden');
        closeAllPopovers(willOpen ? p.panel : null);
        if (willOpen && typeof onBeforeOpen === 'function') onBeforeOpen(p.panel);
        panel.classList.toggle('hidden', !willOpen);
        qs(p.btn)?.setAttribute('aria-expanded', String(willOpen));
        if (willOpen) {
          if (p.panel === 'freshness-popover') renderFederationMesh();
          else if (p.panel === 'swarm-switcher-popover') N.swarm?.renderSwitcherList?.();
          else if (p.panel === 'sw-tokens-popover') N.swarm?.renderTokenPopover?.(true);
          else if (p.panel === 'graph-key-popover') renderGraphKeyPopover(panel);
          const focusSwitcherFilter = p.panel === 'swarm-switcher-popover';
          const afterOpen = () => {
            clampPopover(panel);
            if (focusSwitcherFilter && !panel.classList?.contains?.('hidden')) {
              const filterInput = qs('switcher-filter-text');
              const searchWrap = qs('swarm-switcher-search-wrap') || filterInput?.parentNode || null;
              if (
                filterInput &&
                typeof filterInput.focus === 'function' &&
                !filterInput.classList?.contains?.('hidden') &&
                (!searchWrap || !searchWrap.classList?.contains?.('hidden'))
              ) {
                filterInput.focus();
              }
            }
          };
          if (typeof requestAnimationFrame === 'function') requestAnimationFrame(afterOpen);
          else afterOpen();
        } else {
          resetPopoverClamp(panel);
          clearPopoverContent(p.panel);
        }
      });
    }
    const keepOpenSel = '.popover-anchor, .graph-controls, .legend-popover, .details-popover, dialog[open], #sw-outcome[open], .picker10, #swarm-blockers-panel, #swarm-input-bar, #sw-ov-goal-bar';
    document.addEventListener('click', (e) => {
      const target = e?.target;
      if (!target) return;
      // Ignore clicks whose target was detached synchronously during handling
      // (e.g. "Show more" re-rendering its list inside #start-profiles).
      if (target.isConnected === false) return;
      if (typeof e.composedPath === 'function') {
        const path = e.composedPath();
        if (Array.isArray(path) && path.some((node) =>
          node && typeof node === 'object' && (
            (typeof node.matches === 'function' && node.matches(keepOpenSel)) ||
            (node.id === 'sw-outcome' && node.open) ||
            (node.tagName && String(node.tagName).toLowerCase() === 'dialog' && node.open) ||
            node.classList?.contains?.('details-popover') ||
            node.classList?.contains?.('popover-anchor') ||
            node.classList?.contains?.('legend-popover') ||
            node.classList?.contains?.('graph-controls') ||
            node.id === 'swarm-blockers-panel' ||
            node.id === 'swarm-input-bar' ||
            node.id === 'sw-ov-goal-bar'
          )
        )) {
          return;
        }
      }
      if (typeof target.closest === 'function' && target.closest(keepOpenSel)) {
        return;
      }
      const openOutcome = qs('sw-outcome');
      if (openOutcome?.open && (target === openOutcome || openOutcome.contains?.(target))) {
        return;
      }
      const keyWasOpen = isElOpen(qs('graph-key-popover'));
      closeAllPopovers();
      if (keyWasOpen) {
        const ae = typeof document !== 'undefined' ? document.activeElement : null;
        if (!ae || ae === document.body || ae === document.documentElement) {
          qs('btn-graph-key')?.focus?.();
        }
      }
    });
  }

  // Accessible confirmation dialog strictly for irreversible operations.
  let activeConfirm = null;
  let activeCancel = null;

  function dismissConfirmDialog() {
    const dlg = qs('confirm-dialog');
    const onCancel = activeCancel;
    activeConfirm = null;
    activeCancel = null;
    if (dlg?.open) dlg.close();
    if (typeof onCancel === 'function') onCancel();
  }

  function openConfirmDialog(cfg) {
    const dlg = qs('confirm-dialog');
    const okBtn = qs('btn-confirm-ok');
    const cancelBtn = qs('btn-confirm-cancel');
    const errEl = qs('confirm-error');
    if (!dlg || !okBtn) return;

    const apply = (c) => {
      qs('confirm-title').textContent = c.title || 'Confirm action';
      qs('confirm-body').textContent = c.body || '';
      okBtn.textContent = c.confirmLabel || 'Confirm';
      okBtn.className = c.danger === false ? 'btn-primary' : 'btn-danger';
      okBtn.disabled = false;
      cancelBtn.disabled = false;
      if (c.error) {
        (qs('confirm-error-text') || errEl).textContent = N.fmt.redactPaths(c.error);
        errEl.classList.remove('hidden');
      } else {
        (qs('confirm-error-text') || errEl).textContent = '';
        errEl.classList.add('hidden');
      }
      activeConfirm = c.onConfirm || null;
      activeCancel = c.onCancel || null;
    };

    apply(cfg);
    if (!dlg.open) {
      if (typeof dlg.showModal === 'function') dlg.showModal();
      else dlg.setAttribute('open', 'open');
    }
  }

  function bindConfirmDialog() {
    const dlg = qs('confirm-dialog');
    if (!dlg) return;
    qs('btn-confirm-cancel')?.addEventListener('click', dismissConfirmDialog);
    dlg.addEventListener('click', (e) => {
      if (e.target === dlg) dismissConfirmDialog();
    });
    dlg.addEventListener('cancel', (e) => {
      e.preventDefault();
      dismissConfirmDialog();
    });
    qs('btn-confirm-ok')?.addEventListener('click', async () => {
      const handler = activeConfirm;
      if (!handler) {
        dismissConfirmDialog();
        return;
      }
      const okBtn = qs('btn-confirm-ok');
      const cancelBtn = qs('btn-confirm-cancel');
      const errEl = qs('confirm-error');
      const prevLabel = okBtn.textContent;
      okBtn.disabled = true;
      cancelBtn.disabled = true;
      okBtn.textContent = 'Working…';
      errEl.classList.add('hidden');

      const apiObj = {
        escalate: (nextCfg) => openConfirmDialog(nextCfg),
        close: () => {
          activeConfirm = null;
          activeCancel = null;
          if (dlg.open) dlg.close();
        },
        setError: (msg) => {
          (qs('confirm-error-text') || errEl).textContent = N.fmt.redactPaths(msg);
          errEl.classList.remove('hidden');
          okBtn.disabled = false;
          cancelBtn.disabled = false;
          okBtn.textContent = prevLabel;
        },
      };

      try {
        await handler(apiObj);
      } catch (err) {
        apiObj.setError(err.message || 'Action failed.');
      }
    });
  }

  function bindTablistKeyboard(selector, onActivate) {
    const list = document.querySelector(selector);
    if (!list) return;
    list.addEventListener('keydown', (e) => {
      if (e.ctrlKey || e.metaKey || e.altKey) return;
      const tabs = Array.from(list.querySelectorAll('[role="tab"]')).filter(tab => !tab.hidden && !tab.classList?.contains?.('hidden'));
      const idx = tabs.indexOf(document.activeElement);
      if (idx < 0) return;
      let next = -1;
      if (e.key === 'ArrowRight') next = (idx + 1) % tabs.length;
      else if (e.key === 'ArrowLeft') next = (idx - 1 + tabs.length) % tabs.length;
      else if (e.key === 'Home') next = 0;
      else if (e.key === 'End') next = tabs.length - 1;
      if (next >= 0) {
        e.preventDefault();
        tabs[next].focus();
        onActivate(tabs[next]);
      }
    });
  }

  const MODAL_DIALOG_IDS = ['confirm-dialog', 'replay', 'sw-outcome', 'nectere-transcript-dialog'];

  function isDialogElOpen(dlg) {
    if (!dlg || dlg.isConnected === false) return false;
    if (dlg.open) return true;
    const openAttr = typeof dlg.getAttribute === 'function' ? dlg.getAttribute('open') : null;
    return openAttr !== null && openAttr !== undefined;
  }

  function hasOpenDialog() {
    for (let i = 0; i < MODAL_DIALOG_IDS.length; i += 1) {
      if (isDialogElOpen(qs(MODAL_DIALOG_IDS[i]))) return true;
    }
    if (typeof document !== 'undefined' && typeof document.querySelector === 'function') {
      try {
        if (isDialogElOpen(document.querySelector('dialog[open]'))) return true;
      } catch (_) {}
    }
    return false;
  }

  function bindEscapeHandler(onDismissSurface) {
    let escapePre = null;
    document.addEventListener('keydown', (e) => {
      if (!e || e.key !== 'Escape' || e.ctrlKey || e.metaKey || e.altKey) {
        escapePre = null;
        return;
      }
      escapePre = {
        event: e,
        hadDialog: hasOpenDialog(),
        hadPopover: hasOpenPopover(),
        hadKeyPopover: isElOpen(qs('graph-key-popover')),
        hadRail: hasOpenRightRail(),
      };
    }, true);

    document.addEventListener('keydown', (e) => {
      if (!e || e.key !== 'Escape' || e.ctrlKey || e.metaKey || e.altKey) return;
      if (e.defaultPrevented) return;
      const pre = escapePre && escapePre.event === e ? escapePre : null;
      escapePre = null;
      if (hasOpenDialog() || pre?.hadDialog) return;
      if (hasOpenPopover() || pre?.hadPopover) {
        const restoreKeyFocus = Boolean(isElOpen(qs('graph-key-popover')) || pre?.hadKeyPopover);
        closeAllPopovers();
        if (restoreKeyFocus) qs('btn-graph-key')?.focus?.();
        e.preventDefault?.();
        e.stopImmediatePropagation?.();
        return;
      }
      if (pre?.hadRail && !hasOpenRightRail()) {
        e.preventDefault?.();
        e.stopImmediatePropagation?.();
        return;
      }
      if (hasOpenRightRail()) {
        closeRightRail();
        e.preventDefault?.();
        e.stopImmediatePropagation?.();
        return;
      }
      if (typeof onDismissSurface === 'function') {
        if (onDismissSurface()) {
          e.preventDefault?.();
          e.stopImmediatePropagation?.();
        }
      }
    });
  }

  const MODEL_ICON_PACK_KEY = 'nectere.modelIconPack';
  const MESH_PLACEMENT_POLICY_KEY = 'nectere.meshPlacementPolicy';
  const GRAPH_ORIENTATION_KEY = 'nectere.graphOrientation';
  const PROGRESS_STYLE_KEY = 'nectere.progressStyle';
  const GRAPH_BG_TEXTURE_KEY = 'nectere.graphBgTexture';
  const PLASMA_BRIGHTNESS_KEY = 'nectere.plasmaBrightness';
  const UI_SCALE_KEY = 'nectere.uiScale';
  const MIN_PLASMA_BRIGHTNESS = 20;
  const MAX_PLASMA_BRIGHTNESS = 200;
  const DEFAULT_PLASMA_BRIGHTNESS = 100;
  const DEFAULT_UI_SCALE = 'auto';

  const railApi = {
    RIGHT_RAIL_PANES, syncRightRail, openRightRail, closeRightRail, hasOpenRightRail, hasOpenPopover,
    renderGraphKeyPopover, syncNoticeSlot, setBlockersPanelOpen,
  };

  Object.assign(U, {
    showToast, announceMilestone, isCredentialErrorText, isPeerAuthError, isPeerDegraded,
    formatBytesCompact, formatPeerDisplayName, computeFederationSummary, syncConnectionBanner,
    setAuthExpired, setOutage, renderFederationMesh, updateFreshnessUI, syncSheetBodyPadding,
    clampPopover, closeAllPopovers, bindPopovers, openConfirmDialog, bindConfirmDialog,
    bindTablistKeyboard, hasOpenDialog, bindEscapeHandler, renderGraphKeyPopover,
    ...railApi,
    MODEL_ICON_PACK_KEY, MESH_PLACEMENT_POLICY_KEY, GRAPH_ORIENTATION_KEY, PROGRESS_STYLE_KEY,
    GRAPH_BG_TEXTURE_KEY, PLASMA_BRIGHTNESS_KEY, UI_SCALE_KEY,
    MIN_PLASMA_BRIGHTNESS, MAX_PLASMA_BRIGHTNESS, DEFAULT_PLASMA_BRIGHTNESS, DEFAULT_UI_SCALE,
  });

  // Ensure unified right-rail helpers remain present on N.ui when 03_ui_prefs.js assigns N.ui.
  let _uiObj = Object.assign(N.ui || {}, railApi);
  Object.defineProperty(N, 'ui', {
    configurable: true,
    enumerable: true,
    get() { return _uiObj; },
    set(val) {
      _uiObj = Object.assign(val || {}, railApi);
      Object.defineProperty(N, 'ui', {
        value: _uiObj,
        writable: true,
        configurable: true,
        enumerable: true,
      });
    },
  });
})(window);
