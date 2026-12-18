(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const { qs, esc, trim, redactPaths } = N.fmt;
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
    const id = ++toastSeq;
    const el = document.createElement('div');
    el.className = `toast ${variant}`;
    el.dataset.toastId = String(id);

    const text = document.createElement('span');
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

  function getMeshDegradedHint() {
    return String(getHealthSlice().data?.mesh_degraded_hint || '').trim();
  }

  function isCredentialErrorText(msg) {
    const text = String(msg || '').trim();
    if (!text) return false;
    return /auth[_-]?err|unauthoriz|cred|token|cert|expired|hello_unverified|permission\s*denied|\b401\b|\b403\b/i.test(text);
  }

  function compactPeerId(raw) {
    const s = String(raw || '').trim();
    if (!s) return 'peer';
    if (s.length <= 16) return s;
    if (/^[a-z0-9]{24,}$/i.test(s)) return `${s.slice(0, 8)}…${s.slice(-4)}`;
    return trim(s, 18);
  }

  function isPeerOnline(p) {
    if (!p || typeof p !== 'object') return false;
    if (p.online === true) return true;
    return String(p.state || '').toLowerCase() === 'online';
  }

  function isPeerAuthError(p) {
    if (!p || typeof p !== 'object') return false;
    if (isCredentialErrorText(p.state) || isCredentialErrorText(p.ineligible_reason) || isCredentialErrorText(p.error)) {
      return true;
    }
    return isPeerOnline(p) && p.hello_verified === false;
  }

  function isPeerDegraded(p) {
    if (!p || typeof p !== 'object') return false;
    if (!isPeerOnline(p)) return true;
    if (isPeerAuthError(p)) return true;
    const st = String(p.state || '').toLowerCase();
    if (st && st !== 'online') return true;
    const reason = String(p.ineligible_reason || '').toLowerCase();
    return (
      reason === 'stale_capacity' ||
      reason === 'hello_unverified' ||
      reason === 'no_circuit' ||
      reason === 'inbound_unallowlisted' ||
      reason === 'workspace_only_peer' ||
      reason === 'peer_rejects_self' ||
      reason.startsWith('circuit_') ||
      reason.startsWith('proto_')
    );
  }

  function formatBytesCompact(raw) {
    const n = Number(raw);
    if (!Number.isFinite(n) || n <= 0) return '0B';
    const gib = 1024 * 1024 * 1024;
    const mib = 1024 * 1024;
    if (n >= 10 * gib) return `${Math.round(n / gib)}G`;
    if (n >= gib) return `${(n / gib).toFixed(1)}G`;
    if (n >= mib) return `${Math.round(n / mib)}M`;
    return `${Math.round(n / 1024)}K`;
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
    const isBridgeConnecting = bridgeState === 'connecting';
    const isBridgeReconnecting = bridgeState === 'reconnecting';
    const isBridgeUnavailable = bridgeState === 'unavailable';
    const peers = Array.isArray(snap?.peers) ? snap.peers : [];
    const totalCount = Math.max(Number(snap?.count || 0), peers.length);
    const onlineCount = peers.length
      ? peers.filter(isPeerOnline).length
      : Number(snap?.eligible_count || 0);
    const eligibleCount = Number(snap?.eligible_count ?? peers.filter((p) => p && p.eligible).length);
    const degradedPeers = peers.filter(isPeerDegraded);
    const hasAuthError = isCredentialErrorText(errText) || isCredentialErrorText(lastError) || peers.some(isPeerAuthError);
    const hasIneligibleOnline = configured && onlineCount > 0 && eligibleCount < onlineCount;
    const hasOfflineOrDegraded = configured && ((totalCount > 0 && onlineCount < totalCount) || degradedPeers.length > 0 || hasIneligibleOnline);
    const dualLaneEnabled = Boolean(snap?.dual_lane_enabled);
    const outcomesNegotiated = Boolean(snap?.outcomes_negotiated);
    const gitRefPeers = peers.filter((p) => Boolean(p && (p.supports_git_ref_remote || p.git_ref))).length;
    const gitRefSupported = Boolean(snap?.git_ref_enabled || gitRefPeers > 0);
    const degraded = configured && (hasAuthError || hasOfflineOrDegraded || Boolean(errText) || isBridgeReconnecting || isBridgeUnavailable);
    const needsCredRefresh = authExpired || (configured && hasAuthError) || (!configured && isCredentialErrorText(errText));
    return {
      configured,
      bridgeState,
      reconnectAttempt,
      lastError,
      nextRetryAt,
      isBridgeConnecting,
      snap,
      peers,
      totalCount,
      onlineCount,
      eligibleCount,
      degradedPeers,
      errText,
      hasAuthError,
      hasIneligibleOnline,
      hasOfflineOrDegraded,
      dualLaneEnabled,
      outcomesNegotiated,
      gitRefPeers,
      gitRefSupported,
      degraded,
      needsCredRefresh,
    };
  }

  function isBridgeLifecycleState(state) {
    return state === 'connecting' || state === 'reconnecting' || state === 'unavailable';
  }

  function describeMeshDegradation(mesh) {
    if (mesh.errText) return redactPaths(mesh.errText);
    if (mesh.lastError) return redactPaths(mesh.lastError);
    const details = mesh.degradedPeers.slice(0, 2).map((p) => {
      const name = formatPeerDisplayName(p).primary;
      const reason = String(p.ineligible_reason || p.state || 'offline').replace(/_/g, ' ').trim();
      return `${name}: ${reason}`;
    });
    if (mesh.degradedPeers.length > 2) {
      details.push(`+${mesh.degradedPeers.length - 2} more`);
    }
    return details.join(', ');
  }

  function formatBridgeStatusText(mesh, detail, hint) {
    if (mesh.bridgeState === 'connecting') return 'Comlink bridge is connecting…';
    if (mesh.bridgeState === 'reconnecting') {
      const parts = [
        mesh.reconnectAttempt > 0 ? `attempt ${mesh.reconnectAttempt}` : '',
        detail || '',
        mesh.nextRetryAt ? `next retry ${mesh.nextRetryAt}` : '',
      ].filter(Boolean);
      return `Comlink bridge reconnecting${parts.length ? ` (${parts.join(', ')})` : ''}.`;
    }
    if (mesh.bridgeState === 'unavailable') {
      return `Comlink bridge unavailable${detail ? ` (${detail})` : ''}.${hint ? ` ${hint}` : ''}`;
    }
    return '';
  }

  function syncConnectionBanner() {
    const banner = qs('connection-banner');
    const text = qs('connection-banner-text');
    const refreshBtn = qs('btn-refresh-creds');
    const retryBtn = qs('btn-retry-connection');
    if (!banner || !text) return;

    const { authExpired, outageMessage } = getHealthSlice();
    const mesh = computeFederationSummary();

    if (authExpired) {
      banner.className = 'inline-banner err';
      text.textContent = 'Session credentials expired. Refresh credentials to resume live updates.';
      refreshBtn?.classList.remove('hidden');
      retryBtn?.classList.add('hidden');
      banner.classList.remove('hidden');
      return;
    }
    if (outageMessage) {
      banner.className = 'inline-banner err';
      text.textContent = outageMessage;
      refreshBtn?.classList.toggle('hidden', !(mesh.needsCredRefresh || isCredentialErrorText(outageMessage)));
      retryBtn?.classList.remove('hidden');
      banner.classList.remove('hidden');
      return;
    }
    if (mesh.degraded || (!mesh.configured && isCredentialErrorText(mesh.errText))) {
      const detail = describeMeshDegradation(mesh);
      const isErr = mesh.hasAuthError || mesh.bridgeState === 'unavailable' || (mesh.totalCount > 0 && mesh.onlineCount === 0);
      banner.className = isErr ? 'inline-banner err' : 'inline-banner warn';
      if (mesh.hasAuthError) {
        text.textContent = detail
          ? `Comlink mesh credential or circuit auth error (${detail}). Refresh credentials to restore remote peers.`
          : 'Comlink mesh credential or circuit auth error. Refresh credentials to restore remote peers.';
      } else if (mesh.bridgeState === 'reconnecting' || mesh.bridgeState === 'unavailable') {
        const hint = getMeshDegradedHint() || 'Check that remote peers are running and reachable.';
        text.textContent = formatBridgeStatusText(mesh, detail, hint);
      } else {
        const hint = getMeshDegradedHint() || 'Check that remote peers are running and reachable.';
        text.textContent = detail
          ? `Comlink mesh degraded: ${mesh.onlineCount}/${mesh.totalCount} peers online (${detail}). ${hint}`
          : `Comlink mesh degraded: ${mesh.onlineCount}/${mesh.totalCount} peers online. ${hint}`;
      }
      refreshBtn?.classList.toggle('hidden', !mesh.needsCredRefresh);
      retryBtn?.classList.remove('hidden');
      banner.classList.remove('hidden');
      return;
    }
    refreshBtn?.classList.add('hidden');
    banner.className = 'inline-banner err hidden';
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
    const { authExpired } = getHealthSlice();
    const mesh = computeFederationSummary();
    const badge = qs('freshness-mesh-badge');
    const popover = qs('freshness-popover');
    const section = qs('freshness-mesh-section');
    const summaryEl = qs('freshness-mesh-summary');
    const alertEl = qs('freshness-mesh-alert');
    const peersEl = qs('freshness-mesh-peers');
    const popCredBtn = qs('btn-popover-refresh-creds');

    popCredBtn?.classList.toggle('hidden', !mesh.needsCredRefresh);

    const meshPolicy = effectiveMeshPlacementPolicy(getMeshPlacementPolicy());

    if (!mesh.configured && !mesh.hasAuthError) {
      if (badge) {
        badge.className = 'mesh-badge tnum hidden';
        badge.textContent = '';
        badge.removeAttribute('title');
      }
      if (section) section.classList.add('hidden');
      if (popover) popover.classList.remove('has-mesh');
      if (summaryEl) clearHtml(summaryEl);
      if (alertEl) {
        alertEl.className = 'mesh-alert hidden';
        alertEl.textContent = '';
      }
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
      const policyButtons = [
        ['auto_resource', 'Auto'],
        ['prefer_mesh', 'Mesh'],
        ['local_only', 'Local'],
        ['mesh_only', 'Only'],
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
        <div class="mesh-proto-line mono">${esc(protoParts.join(' · '))}</div>
      `;
      setHtmlIfChanged(summaryEl, nextSummaryHtml);
      bindMeshPolicyControls(summaryEl);
    }

    if (alertEl) {
      const { authExpired } = getHealthSlice();
      if (!authExpired && (mesh.errText || mesh.degraded || mesh.isBridgeConnecting)) {
        const detail = describeMeshDegradation(mesh);
        const hint = getMeshDegradedHint() || 'Check that remote peers are running and reachable.';
        alertEl.className = `mesh-alert ${isErr ? 'err' : 'warn'}`;
        alertEl.textContent = mesh.hasAuthError
          ? (detail ? `Auth/credential issue (${detail}) — refresh credentials.` : 'Auth/credential issue on Comlink mesh — refresh credentials.')
          : (hasBridgeState
            ? formatBridgeStatusText(mesh, detail, hint)
            : (detail ? `Degraded peers (${detail}) — ${hint}` : `Comlink peers degraded or offline — ${hint}`));
      } else {
        alertEl.className = 'mesh-alert hidden';
        alertEl.textContent = '';
      }
    }

    if (peersEl) {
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
        ? `<div class="muted-text">${esc(hasBridgeState ? formatBridgeStatusText(mesh, '', '') : 'No federation peers configured in directory yet.')}</div>`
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
          const rowClass = `mesh-peer-row is-crown-card ${rowTone}`;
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
            <div class="${rowClass}" title="${esc(titleParts.join(' · '))}">
              <div class="mesh-slot-crown" data-progress-style="${esc(progressStyle)}" aria-hidden="true">${crownHtml}</div>
              <div class="mesh-card-body">
                ${heatPct > 0 ? `<div class="mesh-heat-wash" style="width:${heatPct}%;" aria-hidden="true"></div>` : ''}
                <span class="mesh-card-edge" aria-hidden="true"></span>
                <div class="mesh-peer-top">
                  <span class="mesh-peer-name">
                    <span class="mesh-peer-label">${esc(primary)}</span>
                  </span>
                  <span class="mesh-peer-state ${rightTone} mono tnum">${esc(rightText)}</span>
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
      setHtmlIfChanged(peersEl, nextPeersHtml);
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

  function syncSheetBodyPadding() {
    const app = document.querySelector('.app');
    if (!app) return;
    const swOpen = !qs('sw-inspector-panel')?.classList.contains('hidden');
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

  const staticPopovers = [
    { btn: 'freshness-btn', panel: 'freshness-popover' },
    { btn: 'btn-swarm-switcher', panel: 'swarm-switcher-popover' },
    { btn: 'btn-swarm-more', panel: 'swarm-more-menu' },
    { btn: 'btn-sw-tokens', panel: 'sw-tokens-popover' },
  ];

  function hasOpenPopover() {
    for (const p of staticPopovers) {
      if (!qs(p.panel)?.classList.contains('hidden')) return true;
    }
    return Boolean(document.querySelector('.legend-popover:not(.hidden), .details-popover[open]'));
  }

  function clearPopoverContent(panelId) {
    if (panelId === 'freshness-popover') {
      clearHtml(qs('freshness-mesh-peers'));
    } else if (panelId === 'swarm-switcher-popover') {
      if (N.swarm?.clearSwitcherDom) N.swarm.clearSwitcherDom();
      else clearHtml(qs('swarm-switcher-list'));
    } else if (panelId === 'sw-tokens-popover') {
      clearHtml(qs('sw-tokens-popover'));
    }
  }

  function closeAllPopovers(exceptPanelId = null) {
    for (const p of staticPopovers) {
      if (p.panel === exceptPanelId) continue;
      const panel = qs(p.panel);
      const wasOpen = Boolean(panel && !panel.classList.contains('hidden'));
      panel?.classList.add('hidden');
      qs(p.btn)?.setAttribute('aria-expanded', 'false');
      if (wasOpen) {
        resetPopoverClamp(panel);
        clearPopoverContent(p.panel);
      }
    }
    if (exceptPanelId !== 'swarm-peers-drawer') {
      N.swarm?.closeWorkspacePeersDrawer?.();
    }
    document.querySelectorAll('.legend-popover').forEach((el) => {
      if (el.id !== exceptPanelId) el.classList.add('hidden');
    });
    document.querySelectorAll('.details-popover[open]').forEach((el) => {
      if (el.id !== exceptPanelId) el.open = false;
    });
  }

  function bindPopovers(onBeforeOpen) {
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
          requestAnimationFrame(() => clampPopover(panel));
        } else {
          resetPopoverClamp(panel);
          clearPopoverContent(p.panel);
        }
      });
    }
    document.addEventListener('click', (e) => {
      if (!e.target.closest('.popover-anchor, .graph-controls, .legend-popover, .details-popover')) {
        closeAllPopovers();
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
        errEl.textContent = N.fmt.redactPaths(c.error);
        errEl.classList.remove('hidden');
      } else {
        errEl.textContent = '';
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
          errEl.textContent = N.fmt.redactPaths(msg);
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

  function bindEscapeHandler(onDismissSurface) {
    document.addEventListener('keydown', (e) => {
      if (e.key !== 'Escape' || e.ctrlKey || e.metaKey || e.altKey) return;
      if (qs('confirm-dialog')?.open || qs('replay')?.open) return;
      if (hasOpenPopover()) {
        closeAllPopovers();
        return;
      }
      if (typeof onDismissSurface === 'function') onDismissSurface();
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
  const GRAPH_BG_SLIDER_HUES = Object.freeze({
    krypton: '#34d399',
    hydrogen: '#f43f5e',
    helium: '#fbbf24',
    neon: '#ff5722',
    titanium: '#60a5fa',
    argon: '#a855f7',
    off: '',
  });
  const VALID_MODEL_ICON_PACKS = new Set(['elements', 'physics', 'text']);
  const VALID_MESH_PLACEMENT_POLICIES = new Set(['auto_resource', 'prefer_mesh', 'local_only', 'mesh_only']);
  const VALID_PROGRESS_STYLES = new Set(['studio', 'breakout', 'pulse', 'equalizer', 'hatch', 'charge']);
  const VALID_UI_SCALES = new Set(['auto', '100', '125', '150']);
  const GRAPH_BG_TEXTURE_ALIASES = Object.freeze({
    strokes: 'strokes', default: 'strokes', flow: 'strokes',
    ascii: 'ascii',
    braille: 'braille',
    hex: 'hex', binary: 'hex',
    katakana: 'katakana', matrix: 'katakana',
    circuit: 'circuit',
    halftone: 'halftone', dots: 'halftone',
    blocks: 'blocks',
    runes: 'runes',
    topo: 'topo', contour: 'topo', contours: 'topo',
  });

  Object.assign(U, {
    showToast, announceMilestone, isCredentialErrorText, isPeerAuthError, isPeerDegraded,
    formatBytesCompact, formatPeerDisplayName, computeFederationSummary, syncConnectionBanner,
    setAuthExpired, setOutage, renderFederationMesh, updateFreshnessUI, syncSheetBodyPadding,
    clampPopover, closeAllPopovers, bindPopovers, openConfirmDialog, bindConfirmDialog,
    bindTablistKeyboard, bindEscapeHandler,
    MODEL_ICON_PACK_KEY, MESH_PLACEMENT_POLICY_KEY, GRAPH_ORIENTATION_KEY, PROGRESS_STYLE_KEY,
    GRAPH_BG_TEXTURE_KEY, PLASMA_BRIGHTNESS_KEY, UI_SCALE_KEY,
    MIN_PLASMA_BRIGHTNESS, MAX_PLASMA_BRIGHTNESS, DEFAULT_PLASMA_BRIGHTNESS, DEFAULT_UI_SCALE,
    GRAPH_BG_SLIDER_HUES, VALID_MODEL_ICON_PACKS, VALID_MESH_PLACEMENT_POLICIES,
    VALID_PROGRESS_STYLES, VALID_UI_SCALES, GRAPH_BG_TEXTURE_ALIASES,
  });
})(window);
