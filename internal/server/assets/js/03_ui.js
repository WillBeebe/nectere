(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const { qs, esc, trim, redactPaths } = N.fmt;

  let toastSeq = 0;
  function showToast(message, opts = {}) {
    const region = qs('toast-region');
    if (!region) return;
    const { variant = 'info', undoLabel = '', onUndo = null, durationMs = 4600 } = opts;
    const id = ++toastSeq;
    const el = document.createElement('div');
    el.className = `toast ${variant}`;
    el.dataset.toastId = String(id);

    const text = document.createElement('span');
    text.textContent = message;
    el.appendChild(text);

    const dismiss = () => {
      if (el.parentNode) el.parentNode.removeChild(el);
    };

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
    setTimeout(dismiss, durationMs);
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
    const peers = Array.isArray(snap?.peers) ? snap.peers : [];
    const totalCount = Math.max(Number(snap?.count || 0), peers.length);
    const onlineCount = peers.length
      ? peers.filter(isPeerOnline).length
      : Number(snap?.eligible_count || 0);
    const eligibleCount = Number(snap?.eligible_count ?? peers.filter((p) => p && p.eligible).length);
    const degradedPeers = peers.filter(isPeerDegraded);
    const hasAuthError = isCredentialErrorText(errText) || peers.some(isPeerAuthError);
    const hasIneligibleOnline = configured && onlineCount > 0 && eligibleCount < onlineCount;
    const hasOfflineOrDegraded = configured && ((totalCount > 0 && onlineCount < totalCount) || degradedPeers.length > 0 || hasIneligibleOnline);
    const dualLaneEnabled = Boolean(snap?.dual_lane_enabled);
    const outcomesNegotiated = Boolean(snap?.outcomes_negotiated);
    const gitRefPeers = peers.filter((p) => Boolean(p && (p.supports_git_ref_remote || p.git_ref))).length;
    const gitRefSupported = Boolean(snap?.git_ref_enabled || gitRefPeers > 0);
    const degraded = configured && (hasAuthError || hasOfflineOrDegraded || Boolean(errText));
    const needsCredRefresh = authExpired || (configured && hasAuthError) || (!configured && isCredentialErrorText(errText));
    return {
      configured,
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

  function describeMeshDegradation(mesh) {
    if (mesh.errText) return redactPaths(mesh.errText);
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
      const isErr = mesh.hasAuthError || (mesh.totalCount > 0 && mesh.onlineCount === 0);
      banner.className = isErr ? 'inline-banner err' : 'inline-banner warn';
      if (mesh.hasAuthError) {
        text.textContent = detail
          ? `Comlink mesh credential or circuit auth error (${detail}). Refresh credentials to restore remote peers.`
          : 'Comlink mesh credential or circuit auth error. Refresh credentials to restore remote peers.';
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
      if (summaryEl) summaryEl.innerHTML = '';
      if (alertEl) {
        alertEl.className = 'mesh-alert hidden';
        alertEl.textContent = '';
      }
      if (peersEl) peersEl.innerHTML = '';
      return;
    }

    ensureMeshPrefsLoaded();

    const isErr = mesh.hasAuthError || (mesh.totalCount > 0 && mesh.onlineCount === 0);
    const badgeTone = isErr ? 'is-err' : (mesh.degraded ? 'is-warn' : 'is-ok');
    if (badge) {
      badge.textContent = mesh.totalCount > 0
        ? `Mesh ${mesh.eligibleCount}/${mesh.totalCount}`
        : (mesh.hasAuthError ? 'Mesh auth' : 'Mesh 0/0');
      badge.className = `mesh-badge tnum ${badgeTone}`;
      badge.title = `Comlink v2 mesh: ${mesh.eligibleCount}/${mesh.totalCount} eligible (${mesh.onlineCount} online)${mesh.dualLaneEnabled ? ' · dual_lane' : ''}${mesh.gitRefSupported ? ' · git_ref' : ''} · policy=${meshPolicy}`;
    }

    if (section) section.classList.remove('hidden');
    if (popover) popover.classList.add('has-mesh');

    if (summaryEl) {
      const selfHost = String(mesh.snap?.host_label || '').trim()
        || (mesh.snap?.self_number ? compactPeerId(mesh.snap.self_number) : '');
      const dotTone = isErr ? 'err' : (mesh.degraded ? 'warn' : 'ok');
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
      const nextSummaryHtml = `
        <div class="mesh-summary-head">
          <span class="mesh-summary-title">
            <span class="status-dot ${dotTone}" aria-hidden="true"></span>
            <span>Mesh <strong class="tnum">${esc(mesh.eligibleCount)}/${esc(mesh.totalCount)}</strong> <span class="muted-text">(${esc(mesh.onlineCount)} online)</span></span>
          </span>
          ${selfHost ? `<span class="mesh-self-tag mono" title="${esc(mesh.snap?.self_number || selfHost)}">self: ${esc(selfHost)}</span>` : ''}
        </div>
        ${capParts.length ? `<div class="mesh-summary-caps mesh-cap-line mono tnum">${esc(capParts.join(' · '))}</div>` : ''}
        <div class="mesh-policy-seg" role="group" aria-label="Mesh placement policy" data-mesh-policy-row>${policyButtons}</div>
        <div class="mesh-proto-line mono">${esc(protoParts.join(' · '))}</div>
      `;
      if (summaryEl.innerHTML !== nextSummaryHtml) summaryEl.innerHTML = nextSummaryHtml;
      bindMeshPolicyControls(summaryEl);
    }

    if (alertEl) {
      const { authExpired } = getHealthSlice();
      if (!authExpired && (mesh.errText || mesh.degraded)) {
        const detail = describeMeshDegradation(mesh);
        const hint = getMeshDegradedHint() || 'Check that remote peers are running and reachable.';
        alertEl.className = `mesh-alert ${isErr ? 'err' : 'warn'}`;
        alertEl.textContent = mesh.hasAuthError
          ? (detail ? `Auth/credential issue (${detail}) — refresh credentials.` : 'Auth/credential issue on Comlink mesh — refresh credentials.')
          : (detail ? `Degraded peers (${detail}) — ${hint}` : `Comlink peers degraded or offline — ${hint}`);
      } else {
        alertEl.className = 'mesh-alert hidden';
        alertEl.textContent = '';
      }
    }

    if (peersEl) {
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
        ? '<div class="muted-text">No federation peers configured in directory yet.</div>'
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
          let crownHtml = '';
          for (let i = 0; i < totalTicks; i++) {
            const lit = i < litTicks;
            const inner = progressStyle === 'equalizer'
              ? '<span class="ms-eq-3"></span><span class="ms-eq-2"></span><span class="ms-eq-1"></span>'
              : (progressStyle === 'charge' && lit ? '<span class="ms-chg"></span><span class="ms-chg"></span>' : '');
            crownHtml += `<span class="mesh-slot-pip${lit ? ` ${pipCls}` : ''}">${inner}</span>`;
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
      if (peersEl.innerHTML !== nextPeersHtml) peersEl.innerHTML = nextPeersHtml;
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
    const meshSuffix = mesh.configured ? ` · Mesh ${mesh.eligibleCount}/${mesh.totalCount} eligible (${mesh.onlineCount} online)` : '';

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
      btn.className = mesh.hasAuthError
        ? 'freshness-btn is-err'
        : (mesh.degraded ? 'freshness-btn is-warn' : 'freshness-btn is-ok');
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

  function clampPopover(panel) {
    if (!panel || panel.classList.contains('hidden')) return;
    panel.style.transform = '';
    const rect = panel.getBoundingClientRect();
    const pad = 10;
    let dx = 0;
    if (rect.right > window.innerWidth - pad) dx = (window.innerWidth - pad) - rect.right;
    if (rect.left + dx < pad) dx = pad - rect.left;
    if (dx !== 0) panel.style.transform = `translateX(${Math.round(dx)}px)`;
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
    return Boolean(document.querySelector('.legend-popover:not(.hidden)'));
  }

  function closeAllPopovers(exceptPanelId = null) {
    for (const p of staticPopovers) {
      if (p.panel === exceptPanelId) continue;
      qs(p.panel)?.classList.add('hidden');
      qs(p.btn)?.setAttribute('aria-expanded', 'false');
    }
    if (exceptPanelId !== 'swarm-peers-drawer') {
      N.swarm?.closeWorkspacePeersDrawer?.();
    }
    document.querySelectorAll('.legend-popover').forEach((el) => {
      if (el.id !== exceptPanelId) el.classList.add('hidden');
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
        if (willOpen) requestAnimationFrame(() => clampPopover(panel));
      });
    }
    document.addEventListener('click', (e) => {
      if (!e.target.closest('.popover-anchor') && !e.target.closest('.graph-controls') && !e.target.closest('.legend-popover')) {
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
      const tabs = Array.from(list.querySelectorAll('[role="tab"]'));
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
      if (qs('confirm-dialog')?.open) return;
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
  let prefsEpoch = 0;
  let meshPrefEpoch = 0;
  let meshPrefsLoaded = false;
  let meshPrefsInFlight = false;
  let brightnessSaveTimer = null;
  let syncingGraphTexInSet = false;

  function normalizePlasmaBrightness(val) {
    if (val === null || val === undefined || val === '') return DEFAULT_PLASMA_BRIGHTNESS;
    const raw = typeof val === 'string' ? val.trim().replace(/%$/, '') : val;
    const n = Number(raw);
    if (!Number.isFinite(n) || n <= 0) return DEFAULT_PLASMA_BRIGHTNESS;
    return Math.max(MIN_PLASMA_BRIGHTNESS, Math.min(MAX_PLASMA_BRIGHTNESS, Math.round(n)));
  }

  function readLocalPlasmaBrightness() {
    try {
      const raw = root.localStorage?.getItem(PLASMA_BRIGHTNESS_KEY);
      return normalizePlasmaBrightness(raw);
    } catch (_) {
      return DEFAULT_PLASMA_BRIGHTNESS;
    }
  }

  function writeLocalPlasmaBrightness(val) {
    try {
      root.localStorage?.setItem(PLASMA_BRIGHTNESS_KEY, String(normalizePlasmaBrightness(val)));
    } catch (_) {}
  }

  function applyPlasmaBrightnessDOM(val) {
    const pct = normalizePlasmaBrightness(val);
    const b = pct / 100;
    const docEl = document.documentElement;
    if (!docEl || !docEl.style) return;
    const badgeBright = b <= 1 ? (0.45 + 0.55 * b) : (1 + (b - 1) * 0.48);
    const badgeSat = b <= 1 ? (0.25 + 0.75 * b) : (1 + (b - 1) * 0.65);
    const hi = Math.max(0, b - 1);
    const glowBlur = hi > 0.01 ? `${(hi * 7.5).toFixed(2)}px` : '0px';
    const glowMix = hi > 0.01 ? `${Math.round(hi * 58)}%` : '0%';
    const mistOp = Math.max(0.25, Math.min(1.65, b <= 1 ? (0.25 + 0.75 * b) : (1 + hi * 0.65)));
    docEl.style.setProperty('--plasma-brightness', b.toFixed(3));
    docEl.style.setProperty('--plasma-badge-bright', badgeBright.toFixed(3));
    docEl.style.setProperty('--plasma-badge-sat', badgeSat.toFixed(3));
    docEl.style.setProperty('--plasma-glow-blur', glowBlur);
    docEl.style.setProperty('--plasma-glow-mix', glowMix);
    docEl.style.setProperty('--plasma-mist-opacity', mistOp.toFixed(3));
  }

  function setPlasmaSliderHue(themeId) {
    const docEl = document.documentElement;
    if (!docEl || !docEl.style) return;
    const clean = String(themeId || '').trim().toLowerCase();
    const hue = GRAPH_BG_SLIDER_HUES[clean] || '';
    if (hue) docEl.style.setProperty('--plasma-slider-hue', hue);
    else docEl.style.removeProperty('--plasma-slider-hue');
  }

  function normalizeGraphOrientation(orient) {
    return String(orient || '').trim().toUpperCase() === 'LR' ? 'LR' : 'TD';
  }

  function normalizeProgressStyle(style) {
    const clean = String(style || '').trim().toLowerCase();
    return VALID_PROGRESS_STYLES.has(clean) ? clean : 'breakout';
  }

  function normalizeModelIconPack(pack) {
    const clean = String(pack || '').trim().toLowerCase();
    return VALID_MODEL_ICON_PACKS.has(clean) ? clean : 'elements';
  }

  function normalizeMeshPlacementPolicy(policy) {
    const clean = String(policy || '').trim().toLowerCase();
    return VALID_MESH_PLACEMENT_POLICIES.has(clean) ? clean : '';
  }

  function effectiveMeshPlacementPolicy(policy) {
    return normalizeMeshPlacementPolicy(policy) || 'auto_resource';
  }

  function readLocalModelIconPack() {
    try {
      const raw = root.localStorage?.getItem(MODEL_ICON_PACK_KEY);
      return normalizeModelIconPack(raw);
    } catch (_) {
      return 'elements';
    }
  }

  function readLocalMeshPlacementPolicy() {
    try {
      const raw = root.localStorage?.getItem(MESH_PLACEMENT_POLICY_KEY);
      return normalizeMeshPlacementPolicy(raw);
    } catch (_) {
      return '';
    }
  }

  function writeLocalModelIconPack(pack) {
    try {
      root.localStorage?.setItem(MODEL_ICON_PACK_KEY, pack);
    } catch (_) {}
  }

  function writeLocalMeshPlacementPolicy(policy) {
    try {
      root.localStorage?.setItem(MESH_PLACEMENT_POLICY_KEY, policy || '');
    } catch (_) {}
  }

  function readLocalGraphOrientation() {
    try {
      const raw = root.localStorage?.getItem(GRAPH_ORIENTATION_KEY);
      return normalizeGraphOrientation(raw);
    } catch (_) {
      return 'TD';
    }
  }

  function writeLocalGraphOrientation(orient) {
    try {
      root.localStorage?.setItem(GRAPH_ORIENTATION_KEY, normalizeGraphOrientation(orient));
    } catch (_) {}
  }

  function readLocalProgressStyle() {
    try {
      const raw = root.localStorage?.getItem(PROGRESS_STYLE_KEY);
      return normalizeProgressStyle(raw);
    } catch (_) {
      return 'breakout';
    }
  }

  function writeLocalProgressStyle(style) {
    try {
      root.localStorage?.setItem(PROGRESS_STYLE_KEY, normalizeProgressStyle(style));
    } catch (_) {}
  }

  function normalizeGraphBgTexture(tex) {
    const clean = String(tex || '').trim().toLowerCase();
    return Object.prototype.hasOwnProperty.call(GRAPH_BG_TEXTURE_ALIASES, clean)
      ? GRAPH_BG_TEXTURE_ALIASES[clean]
      : 'strokes';
  }

  function readLocalGraphBgTexture() {
    try {
      const raw = root.localStorage?.getItem(GRAPH_BG_TEXTURE_KEY);
      return normalizeGraphBgTexture(raw);
    } catch (_) {
      return 'strokes';
    }
  }

  function writeLocalGraphBgTexture(tex) {
    try {
      root.localStorage?.setItem(GRAPH_BG_TEXTURE_KEY, normalizeGraphBgTexture(tex));
    } catch (_) {}
  }

  function normalizeUIScale(val) {
    if (val === null || val === undefined || val === '') return DEFAULT_UI_SCALE;
    const clean = String(val).trim().toLowerCase().replace(/%$/, '').trim();
    return VALID_UI_SCALES.has(clean) ? clean : DEFAULT_UI_SCALE;
  }

  function readLocalUIScale() {
    try {
      const raw = root.localStorage?.getItem(UI_SCALE_KEY);
      return normalizeUIScale(raw);
    } catch (_) {
      return DEFAULT_UI_SCALE;
    }
  }

  function writeLocalUIScale(val) {
    try {
      root.localStorage?.setItem(UI_SCALE_KEY, normalizeUIScale(val));
    } catch (_) {}
  }

  function applyUIScaleDOM(val) {
    const next = normalizeUIScale(val);
    const docEl = typeof document !== 'undefined' ? document.documentElement : null;
    if (docEl && typeof docEl.setAttribute === 'function') {
      docEl.setAttribute('data-ui-scale', next);
    }
    return next;
  }

  function ensureUiPrefs() {
    if (N.store) return N.store.getState().prefs;
    if (!N.state) N.state = {};
    if (!N.state.uiPrefs || typeof N.state.uiPrefs !== 'object') {
      N.state.uiPrefs = {
        modelIconPack: readLocalModelIconPack(),
        meshPlacementPolicy: readLocalMeshPlacementPolicy(),
        graphOrientation: readLocalGraphOrientation(),
        progressStyle: readLocalProgressStyle(),
        graphBgTexture: readLocalGraphBgTexture(),
        plasmaBrightness: readLocalPlasmaBrightness(),
        uiScale: readLocalUIScale(),
      };
    } else {
      N.state.uiPrefs.modelIconPack = normalizeModelIconPack(N.state.uiPrefs.modelIconPack);
      if (N.state.uiPrefs.meshPlacementPolicy === undefined) {
        N.state.uiPrefs.meshPlacementPolicy = readLocalMeshPlacementPolicy();
      } else {
        N.state.uiPrefs.meshPlacementPolicy = normalizeMeshPlacementPolicy(N.state.uiPrefs.meshPlacementPolicy);
      }
      if (N.state.uiPrefs.graphOrientation === undefined) {
        N.state.uiPrefs.graphOrientation = readLocalGraphOrientation();
      } else {
        N.state.uiPrefs.graphOrientation = normalizeGraphOrientation(N.state.uiPrefs.graphOrientation);
      }
      if (N.state.uiPrefs.progressStyle === undefined) {
        N.state.uiPrefs.progressStyle = readLocalProgressStyle();
      } else {
        N.state.uiPrefs.progressStyle = normalizeProgressStyle(N.state.uiPrefs.progressStyle);
      }
      if (N.state.uiPrefs.graphBgTexture === undefined) {
        N.state.uiPrefs.graphBgTexture = readLocalGraphBgTexture();
      } else {
        N.state.uiPrefs.graphBgTexture = normalizeGraphBgTexture(N.state.uiPrefs.graphBgTexture);
      }
      if (N.state.uiPrefs.plasmaBrightness === undefined) {
        N.state.uiPrefs.plasmaBrightness = readLocalPlasmaBrightness();
      } else {
        N.state.uiPrefs.plasmaBrightness = normalizePlasmaBrightness(N.state.uiPrefs.plasmaBrightness);
      }
      if (N.state.uiPrefs.uiScale === undefined) {
        N.state.uiPrefs.uiScale = readLocalUIScale();
      } else {
        N.state.uiPrefs.uiScale = normalizeUIScale(N.state.uiPrefs.uiScale);
      }
    }
    return N.state.uiPrefs;
  }

  function getModelIconPack() {
    return ensureUiPrefs().modelIconPack;
  }

  function getGraphOrientation() {
    return ensureUiPrefs().graphOrientation;
  }

  function getProgressStyle() {
    return ensureUiPrefs().progressStyle;
  }

  function getGraphBgTexture() {
    return normalizeGraphBgTexture(ensureUiPrefs().graphBgTexture);
  }

  function getPlasmaBrightness() {
    return normalizePlasmaBrightness(ensureUiPrefs().plasmaBrightness);
  }

  function getUIScale() {
    return normalizeUIScale(ensureUiPrefs().uiScale);
  }

  function syncUIScaleButtons(scale) {
    const activeScale = normalizeUIScale(scale);
    if (typeof document === 'undefined' || typeof document.querySelectorAll !== 'function') return;
    document.querySelectorAll('[data-pref-ui-scale]').forEach((btn) => {
      const raw = btn.dataset?.prefUiScale ?? btn.getAttribute?.('data-pref-ui-scale');
      const active = raw !== undefined && raw !== null && raw !== '' && normalizeUIScale(raw) === activeScale;
      btn.classList.toggle('active', active);
      btn.setAttribute('aria-pressed', String(active));
    });
  }

  function syncPlasmaBrightnessControls(val) {
    const pct = normalizePlasmaBrightness(val);
    const ratio = ((pct - MIN_PLASMA_BRIGHTNESS) / (MAX_PLASMA_BRIGHTNESS - MIN_PLASMA_BRIGHTNESS)) * 100;
    const slider = qs('pref-plasma-brightness');
    if (slider) {
      if (String(slider.value) !== String(pct)) slider.value = String(pct);
      slider.setAttribute('aria-valuenow', String(pct));
      slider.style?.setProperty('--slider-pct', `${ratio.toFixed(2)}%`);
    }
    const resetBtn = qs('pref-plasma-brightness-reset');
    if (resetBtn) {
      resetBtn.textContent = `${pct}%`;
      resetBtn.classList.toggle('is-custom', pct !== DEFAULT_PLASMA_BRIGHTNESS);
      resetBtn.setAttribute('aria-label', pct === DEFAULT_PLASMA_BRIGHTNESS
        ? 'Brightness 100%'
        : `Brightness ${pct}%, click to reset to 100%`);
    }
  }

  function syncGraphOrientationButtons(orient) {
    const next = normalizeGraphOrientation(orient);
    document.querySelectorAll('[data-ov-orient]').forEach((btn) => {
      const on = btn.dataset.ovOrient === next;
      btn.classList.toggle('active', on);
      btn.setAttribute('aria-pressed', String(on));
    });
  }

  function syncProgressStyleButtons(style) {
    const activeStyle = normalizeProgressStyle(style);
    document.querySelectorAll('[data-pref-progress-style]').forEach((btn) => {
      const active = btn.dataset.prefProgressStyle === activeStyle;
      btn.classList.toggle('active', active);
      btn.setAttribute('aria-pressed', String(active));
    });
  }

  function syncGraphBgTextureUI(tex) {
    const activeTex = normalizeGraphBgTexture(tex === undefined ? getGraphBgTexture() : tex);
    if (typeof document === 'undefined') return activeTex;
    if (typeof document.querySelectorAll === 'function') {
      document.querySelectorAll('[data-pref-graph-texture], [data-pref-graph-tex], [data-pref-graph-bg-texture]').forEach((btn) => {
        const raw = btn.dataset?.prefGraphTexture
          ?? btn.dataset?.prefGraphTex
          ?? btn.dataset?.prefGraphBgTexture
          ?? btn.getAttribute?.('data-pref-graph-texture')
          ?? btn.getAttribute?.('data-pref-graph-tex')
          ?? btn.getAttribute?.('data-pref-graph-bg-texture');
        const active = raw !== undefined && raw !== null && raw !== '' && normalizeGraphBgTexture(raw) === activeTex;
        btn.classList?.toggle('active', active);
        btn.setAttribute?.('aria-pressed', String(active));
      });
    }
    const surface = qs('sw-ov-graph-view');
    if (surface && typeof surface.setAttribute === 'function') {
      surface.setAttribute('data-living-texture', activeTex);
    }
    return activeTex;
  }

  function getMeshPlacementPolicy() {
    return normalizeMeshPlacementPolicy(ensureUiPrefs().meshPlacementPolicy);
  }

  function syncModelIconPackButtons(pack) {
    const activePack = normalizeModelIconPack(pack);
    document.querySelectorAll('[data-pref-icon-pack]').forEach((btn) => {
      const active = btn.dataset.prefIconPack === activePack;
      btn.classList.toggle('active', active);
      btn.setAttribute('aria-pressed', String(active));
    });
  }

  function syncMeshPlacementPolicyControls(policy) {
    const effective = effectiveMeshPlacementPolicy(policy);
    const selById = qs('mesh-placement-policy-select');
    if (selById && selById.value !== effective) {
      selById.value = effective;
    }
    document.querySelectorAll('[data-pref-mesh-policy]').forEach((el) => {
      if (el.tagName === 'SELECT') {
        if (el.value !== effective) el.value = effective;
      } else if (el.dataset) {
        const active = el.dataset.prefMeshPolicy === effective;
        el.classList.toggle('active', active);
        el.setAttribute('aria-pressed', String(active));
      }
    });
  }

  function getPrefsEpoch() {
    return N.store ? N.store.getState().prefs.epoch : prefsEpoch;
  }

  function getMeshPrefsEpoch() {
    return N.store ? N.store.getState().prefs.meshEpoch : meshPrefEpoch;
  }

  function setModelIconPack(pack, opts = {}) {
    const next = normalizeModelIconPack(pack);
    if (N.store && N.actions?.prefsUpdated) {
      N.store.dispatch(N.actions.prefsUpdated(
        { modelIconPack: next },
        { fromServer: Boolean(opts.fromServer), expectedEpoch: opts.expectedEpoch }
      ));
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ model_icon_pack: next })).catch(() => {});
      }
      return N.store.getState().prefs.modelIconPack;
    }
    const prefs = ensureUiPrefs();
    const prev = normalizeModelIconPack(prefs.modelIconPack);
    if (!opts.fromServer) {
      prefsEpoch += 1;
    }
    prefs.modelIconPack = next;
    writeLocalModelIconPack(next);
    syncModelIconPackButtons(next);

    if (!opts.fromServer || next !== prev) {
      N.swarm?.onPrefsChanged?.();
    }
    if (opts.persist !== false && N.api?.savePrefs) {
      Promise.resolve(N.api.savePrefs({ model_icon_pack: next })).catch(() => {});
    }
    return next;
  }

  function setGraphOrientation(orient, opts = {}) {
    const next = normalizeGraphOrientation(orient);
    if (N.store && N.actions?.prefsUpdated) {
      N.store.dispatch(N.actions.prefsUpdated(
        { graphOrientation: next },
        { fromServer: Boolean(opts.fromServer), expectedEpoch: opts.expectedEpoch }
      ));
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ graph_orientation: next })).catch(() => {});
      }
      return N.store.getState().prefs.graphOrientation;
    }
    const prefs = ensureUiPrefs();
    const prev = normalizeGraphOrientation(prefs.graphOrientation);
    if (!opts.fromServer) {
      prefsEpoch += 1;
    }
    prefs.graphOrientation = next;
    writeLocalGraphOrientation(next);
    syncGraphOrientationButtons(next);
    if (!opts.fromServer || next !== prev) {
      N.swarm?.onPrefsChanged?.();
    }
    if (opts.persist !== false && N.api?.savePrefs) {
      Promise.resolve(N.api.savePrefs({ graph_orientation: next })).catch(() => {});
    }
    return next;
  }

  function setProgressStyle(style, opts = {}) {
    const next = normalizeProgressStyle(style);
    if (N.store && N.actions?.prefsUpdated) {
      N.store.dispatch(N.actions.prefsUpdated(
        { progressStyle: next },
        { fromServer: Boolean(opts.fromServer), expectedEpoch: opts.expectedEpoch }
      ));
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ progress_style: next })).catch(() => {});
      }
      return N.store.getState().prefs.progressStyle;
    }
    const prefs = ensureUiPrefs();
    const prev = normalizeProgressStyle(prefs.progressStyle);
    if (!opts.fromServer) {
      prefsEpoch += 1;
    }
    prefs.progressStyle = next;
    writeLocalProgressStyle(next);
    syncProgressStyleButtons(next);
    if (!opts.fromServer || next !== prev) {
      N.swarm?.onPrefsChanged?.();
    }
    if (opts.persist !== false && N.api?.savePrefs) {
      Promise.resolve(N.api.savePrefs({ progress_style: next })).catch(() => {});
    }
    return next;
  }

  function applyGraphBgTextureEffects(tex, opts = {}) {
    const next = normalizeGraphBgTexture(tex);
    writeLocalGraphBgTexture(next);
    syncGraphBgTextureUI(next);
    const gridOpts = {
      persist: false,
      fromServer: true,
      broadcast: opts.broadcast !== undefined ? Boolean(opts.broadcast) : !opts.fromServer,
    };
    if (N.graph && typeof N.graph.setGraphBgTexture === 'function') {
      N.graph.setGraphBgTexture(next, gridOpts);
    } else if (N.livingGrid && typeof N.livingGrid.setTexture === 'function') {
      N.livingGrid.setTexture(next, gridOpts);
    }
    return next;
  }

  function setGraphBgTexture(tex, opts = {}) {
    const next = normalizeGraphBgTexture(tex);
    if (N.store && N.actions?.prefsUpdated) {
      const prev = normalizeGraphBgTexture(N.store.getState().prefs.graphBgTexture);
      syncingGraphTexInSet = true;
      try {
        N.store.dispatch(N.actions.prefsUpdated(
          { graphBgTexture: next },
          { fromServer: Boolean(opts.fromServer), expectedEpoch: opts.expectedEpoch }
        ));
      } finally {
        syncingGraphTexInSet = false;
      }
      const cur = normalizeGraphBgTexture(N.store.getState().prefs.graphBgTexture);
      const changed = cur !== prev;
      if (changed || opts.expectedEpoch === undefined) {
        applyGraphBgTextureEffects(cur, {
          fromServer: Boolean(opts.fromServer),
          broadcast: opts.broadcast !== undefined ? Boolean(opts.broadcast) : !opts.fromServer,
        });
      }
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ graph_bg_texture: cur })).catch(() => {});
      }
      return cur;
    }
    const prefs = ensureUiPrefs();
    if (!opts.fromServer) {
      prefsEpoch += 1;
    }
    prefs.graphBgTexture = next;
    applyGraphBgTextureEffects(next, {
      fromServer: Boolean(opts.fromServer),
      broadcast: opts.broadcast !== undefined ? Boolean(opts.broadcast) : !opts.fromServer,
    });
    if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
      Promise.resolve(N.api.savePrefs({ graph_bg_texture: next })).catch(() => {});
    }
    return next;
  }

  function setPlasmaBrightness(val, opts = {}) {
    const next = normalizePlasmaBrightness(val);
    const persistBrightness = () => {
      if (brightnessSaveTimer) {
        clearTimeout(brightnessSaveTimer);
        brightnessSaveTimer = null;
      }
      if (opts.fromServer || opts.persist === false || !N.api?.savePrefs) return;
      if (opts.debounce) {
        brightnessSaveTimer = setTimeout(() => {
          brightnessSaveTimer = null;
          Promise.resolve(N.api.savePrefs({ plasma_brightness: getPlasmaBrightness() })).catch(() => {});
        }, 160);
      } else {
        Promise.resolve(N.api.savePrefs({ plasma_brightness: next })).catch(() => {});
      }
    };
    if (N.store && N.actions?.prefsUpdated) {
      N.store.dispatch(N.actions.prefsUpdated(
        { plasmaBrightness: next },
        { fromServer: Boolean(opts.fromServer), expectedEpoch: opts.expectedEpoch }
      ));
      applyPlasmaBrightnessDOM(N.store.getState().prefs.plasmaBrightness);
      syncPlasmaBrightnessControls(N.store.getState().prefs.plasmaBrightness);
      N.livingGrid?.setBrightness?.(N.store.getState().prefs.plasmaBrightness, { instant: Boolean(opts.instant || opts.debounce) });
      N.gyro?.redrawAll?.();
      persistBrightness();
      return N.store.getState().prefs.plasmaBrightness;
    }
    const prefs = ensureUiPrefs();
    if (!opts.fromServer) prefsEpoch += 1;
    prefs.plasmaBrightness = next;
    writeLocalPlasmaBrightness(next);
    applyPlasmaBrightnessDOM(next);
    syncPlasmaBrightnessControls(next);
    N.livingGrid?.setBrightness?.(next, { instant: Boolean(opts.instant || opts.debounce) });
    N.gyro?.redrawAll?.();
    persistBrightness();
    return next;
  }

  function setUIScale(val, opts = {}) {
    const next = normalizeUIScale(val);
    if (N.store && N.actions?.prefsUpdated) {
      const wasBound = subscribedStore === N.store;
      const prev = normalizeUIScale(N.store.getState().prefs.uiScale);
      N.store.dispatch(N.actions.prefsUpdated(
        { uiScale: next },
        { fromServer: Boolean(opts.fromServer), expectedEpoch: opts.expectedEpoch }
      ));
      const cur = normalizeUIScale(N.store.getState().prefs.uiScale);
      writeLocalUIScale(cur);
      applyUIScaleDOM(cur);
      syncUIScaleButtons(cur);
      if (!wasBound && (!opts.fromServer || cur !== prev)) {
        N.swarm?.onPrefsChanged?.();
      }
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ ui_scale: cur })).catch(() => {});
      }
      return cur;
    }
    const prefs = ensureUiPrefs();
    const prev = normalizeUIScale(prefs.uiScale);
    if (!opts.fromServer) {
      prefsEpoch += 1;
    }
    prefs.uiScale = next;
    writeLocalUIScale(next);
    applyUIScaleDOM(next);
    syncUIScaleButtons(next);
    if (!opts.fromServer || next !== prev) {
      N.swarm?.onPrefsChanged?.();
    }
    if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
      Promise.resolve(N.api.savePrefs({ ui_scale: next })).catch(() => {});
    }
    return next;
  }

  function setMeshPlacementPolicy(policy, opts = {}) {
    const cleanRaw = String(policy ?? '').trim().toLowerCase();
    const next = cleanRaw === '' ? '' : normalizeMeshPlacementPolicy(cleanRaw);
    if (cleanRaw !== '' && !next) return getMeshPlacementPolicy();

    let epochAtSave = getMeshPrefsEpoch();
    if (N.store && N.actions?.prefsUpdated) {
      N.store.dispatch(N.actions.prefsUpdated(
        { meshPlacementPolicy: next },
        { fromServer: Boolean(opts.fromServer), expectedEpoch: opts.expectedEpoch }
      ));
      epochAtSave = N.store.getState().prefs.meshEpoch;
    } else {
      const prefs = ensureUiPrefs();
      const prev = normalizeMeshPlacementPolicy(prefs.meshPlacementPolicy);
      if (!opts.fromServer) {
        prefsEpoch += 1;
        meshPrefEpoch += 1;
      }
      epochAtSave = meshPrefEpoch;
      prefs.meshPlacementPolicy = next;
      writeLocalMeshPlacementPolicy(next);
      syncMeshPlacementPolicyControls(next);
      if (next !== prev) {
        renderFederationMesh();
        updateFreshnessUI();
      }
    }
    if (!opts.fromServer && opts.persist !== false) {
      const req = N.api?.savePrefs
        ? N.api.savePrefs({ mesh_placement_policy: next })
        : (N.api?.fetch ? N.api.fetch('/api/prefs', { method: 'POST', body: JSON.stringify({ mesh_placement_policy: next }) }) : null);
      if (req) {
        Promise.resolve(req)
          .then((saved) => {
            if (!saved || typeof saved !== 'object' || getMeshPrefsEpoch() !== epochAtSave) return;
            const serverPolicy = normalizeMeshPlacementPolicy(saved.mesh_placement_policy ?? saved.meshPlacementPolicy ?? '');
            if (serverPolicy !== next) {
              setMeshPlacementPolicy(serverPolicy, { persist: false, fromServer: true });
            }
          })
          .catch(() => {});
      }
    }
    return N.store ? N.store.getState().prefs.meshPlacementPolicy : next;
  }

  function ensureMeshPrefsLoaded(force = false) {
    const storeLoaded = Boolean(N.store && N.store.getState().prefs.loaded);
    if (meshPrefsInFlight || ((meshPrefsLoaded || storeLoaded) && !force)) return;
    const loader = N.api?.getPrefs || (N.api?.fetch ? () => N.api.fetch('/api/prefs', { method: 'GET' }) : null);
    if (!loader) return;
    meshPrefsInFlight = true;
    const epochAtStart = getPrefsEpoch();
    Promise.resolve(loader())
      .then((data) => {
        meshPrefsLoaded = true;
        if (!data || typeof data !== 'object' || getPrefsEpoch() !== epochAtStart) return;
        if (N.store && N.actions?.prefsLoaded) {
          N.store.dispatch(N.actions.prefsLoaded(data, { expectedEpoch: epochAtStart }));
          return;
        }
        const raw = data.mesh_placement_policy ?? data.meshPlacementPolicy;
        if (raw !== undefined) {
          setMeshPlacementPolicy(raw, { persist: false, fromServer: true });
        }
        const rawScale = data.ui_scale ?? data.uiScale;
        if (rawScale !== undefined) {
          setUIScale(rawScale, { persist: false, fromServer: true });
        }
        const rawTex = data.graph_bg_texture ?? data.graphBgTexture;
        if (rawTex) {
          setGraphBgTexture(rawTex, { persist: false, fromServer: true });
        }
      })
      .catch(() => {})
      .finally(() => {
        meshPrefsInFlight = false;
      });
  }

  function bindMeshPolicySelectElement(el) {
    if (!el) return;
    const effective = effectiveMeshPlacementPolicy(getMeshPlacementPolicy());
    if (el.tagName === 'SELECT') {
      if (el.value !== effective) el.value = effective;
      if (el.dataset && el.dataset.prefBound === '1') return;
      if (el.dataset) el.dataset.prefBound = '1';
      el.addEventListener?.('click', (e) => e.stopPropagation?.());
      el.addEventListener?.('change', (e) => {
        e.stopPropagation?.();
        setMeshPlacementPolicy(e.target?.value ?? el.value);
      });
      return;
    }
    if (el.dataset) {
      const active = el.dataset.prefMeshPolicy === effective;
      el.classList?.toggle('active', active);
      el.setAttribute?.('aria-pressed', String(active));
      if (el.dataset.prefBound === '1') return;
      el.dataset.prefBound = '1';
      el.addEventListener?.('click', (e) => {
        e.stopPropagation?.();
        if (el.dataset?.prefMeshPolicy) setMeshPlacementPolicy(el.dataset.prefMeshPolicy);
      });
    }
  }

  function bindMeshPolicyControls(container) {
    if (!container) return;
    const list = typeof container.querySelectorAll === 'function'
      ? container.querySelectorAll('[data-pref-mesh-policy]')
      : [];
    if (list && list.length) {
      list.forEach((el) => bindMeshPolicySelectElement(el));
    } else {
      bindMeshPolicySelectElement(qs('mesh-placement-policy-select'));
    }
  }

  let subscribedStore = null;

  function meshSnapKey(snap) {
    if (!snap || typeof snap !== 'object') return '';
    try { return JSON.stringify(snap); } catch (_) { return String(snap); }
  }

  function bindStoreSubscriptions() {
    if (!N.store || typeof N.store.subscribe !== 'function' || subscribedStore === N.store) return;
    subscribedStore = N.store;
    const eq = typeof N.shallowEqual === 'function' ? N.shallowEqual : undefined;

    N.store.subscribe(
      (s) => ({
        snapKey: meshSnapKey(s.mesh.snap),
        error: s.mesh.error,
        authExpired: s.health.authExpired,
        meshDegradedHint: s.health.data?.mesh_degraded_hint || '',
        meshPlacementPolicy: s.prefs.meshPlacementPolicy,
        progressStyle: s.prefs.progressStyle,
        graphBgTheme: s.prefs.graphBgTheme,
      }),
      () => renderFederationMesh(),
      eq
    );

    N.store.subscribe(
      (s) => ({
        lsConnected: s.health.data?.ls_connected ?? null,
        streamMode: s.health.streamMode,
        lastSyncAt: s.health.lastSyncAt,
        consecutiveErrors: s.health.consecutiveErrors,
        authExpired: s.health.authExpired,
        meshSnapKey: meshSnapKey(s.mesh.snap),
        meshError: s.mesh.error,
      }),
      () => updateFreshnessUI(),
      eq
    );

    N.store.subscribe(
      (s) => ({
        authExpired: s.health.authExpired,
        outageMessage: s.health.outageMessage,
        meshDegradedHint: s.health.data?.mesh_degraded_hint || '',
        meshSnapKey: meshSnapKey(s.mesh.snap),
        meshError: s.mesh.error,
      }),
      () => syncConnectionBanner(),
      eq
    );

    N.store.subscribe(
      N.selectors?.selectPrefs || ((s) => s.prefs),
      (nextPrefs, prevPrefs) => {
        const packChanged = nextPrefs.modelIconPack !== prevPrefs?.modelIconPack;
        const orientChanged = nextPrefs.graphOrientation !== prevPrefs?.graphOrientation;
        const styleChanged = nextPrefs.progressStyle !== prevPrefs?.progressStyle;
        const policyChanged = nextPrefs.meshPlacementPolicy !== prevPrefs?.meshPlacementPolicy;
        const bgChanged = nextPrefs.graphBgTheme !== prevPrefs?.graphBgTheme;
        const texChanged = nextPrefs.graphBgTexture !== prevPrefs?.graphBgTexture;
        const brightnessChanged = nextPrefs.plasmaBrightness !== prevPrefs?.plasmaBrightness;
        const uiScaleChanged = nextPrefs.uiScale !== prevPrefs?.uiScale;
        if (packChanged) {
          writeLocalModelIconPack(nextPrefs.modelIconPack);
          syncModelIconPackButtons(nextPrefs.modelIconPack);
        }
        if (orientChanged) {
          writeLocalGraphOrientation(nextPrefs.graphOrientation);
          syncGraphOrientationButtons(nextPrefs.graphOrientation);
        }
        if (styleChanged) {
          writeLocalProgressStyle(nextPrefs.progressStyle);
          syncProgressStyleButtons(nextPrefs.progressStyle);
        }
        if (policyChanged) {
          writeLocalMeshPlacementPolicy(nextPrefs.meshPlacementPolicy);
          syncMeshPlacementPolicyControls(nextPrefs.meshPlacementPolicy);
        }
        if (bgChanged && nextPrefs.graphBgTheme) {
          setPlasmaSliderHue(nextPrefs.graphBgTheme);
          N.livingGrid?.setTheme?.(nextPrefs.graphBgTheme, { persist: false, fromServer: true, broadcast: false });
        }
        if (texChanged && !syncingGraphTexInSet) {
          applyGraphBgTextureEffects(nextPrefs.graphBgTexture, {
            fromServer: true,
            broadcast: false,
          });
        }
        if (brightnessChanged) {
          writeLocalPlasmaBrightness(nextPrefs.plasmaBrightness);
          applyPlasmaBrightnessDOM(nextPrefs.plasmaBrightness);
          syncPlasmaBrightnessControls(nextPrefs.plasmaBrightness);
          N.livingGrid?.setBrightness?.(nextPrefs.plasmaBrightness);
          N.gyro?.redrawAll?.();
        }
        if (uiScaleChanged) {
          writeLocalUIScale(nextPrefs.uiScale);
          applyUIScaleDOM(nextPrefs.uiScale);
          syncUIScaleButtons(nextPrefs.uiScale);
        }
        const onlySilentPrefEdit =
          !packChanged && !orientChanged && !styleChanged && !uiScaleChanged && (
            nextPrefs.meshEpoch !== prevPrefs?.meshEpoch ||
            nextPrefs.brightnessEpoch !== prevPrefs?.brightnessEpoch ||
            nextPrefs.bgEpoch !== prevPrefs?.bgEpoch
          );
        const userVisualLayoutEdit = nextPrefs.epoch !== prevPrefs?.epoch && !onlySilentPrefEdit;
        if (packChanged || orientChanged || styleChanged || uiScaleChanged || userVisualLayoutEdit) {
          N.swarm?.onPrefsChanged?.();
        }
      },
      eq
    );
  }

  function bindPrefsControls() {
    bindStoreSubscriptions();
    syncModelIconPackButtons(getModelIconPack());
    syncGraphOrientationButtons(getGraphOrientation());
    syncProgressStyleButtons(getProgressStyle());
    const initTexture = getGraphBgTexture();
    syncGraphBgTextureUI(initTexture);
    const curGridTex = (N.livingGrid && typeof N.livingGrid.getTexture === 'function')
      ? N.livingGrid.getTexture()
      : N.graph?.getGraphBgTexture?.();
    if (curGridTex !== undefined && normalizeGraphBgTexture(curGridTex) !== initTexture) {
      applyGraphBgTextureEffects(initTexture, { fromServer: true, broadcast: false });
    }
    syncMeshPlacementPolicyControls(getMeshPlacementPolicy());
    const initBrightness = getPlasmaBrightness();
    applyPlasmaBrightnessDOM(initBrightness);
    syncPlasmaBrightnessControls(initBrightness);
    const initScale = getUIScale();
    applyUIScaleDOM(initScale);
    syncUIScaleButtons(initScale);
    setPlasmaSliderHue(N.store ? N.store.getState().prefs.graphBgTheme : N.livingGrid?.getTheme?.());
    ensureMeshPrefsLoaded();
    const brightnessInput = qs('pref-plasma-brightness');
    if (brightnessInput && brightnessInput.dataset.prefBound !== '1') {
      brightnessInput.dataset.prefBound = '1';
      brightnessInput.addEventListener('click', (e) => e.stopPropagation());
      brightnessInput.addEventListener('pointerdown', (e) => e.stopPropagation());
      brightnessInput.addEventListener('input', (e) => {
        e.stopPropagation();
        setPlasmaBrightness(e.target?.value ?? brightnessInput.value, { debounce: true, instant: true });
      });
      brightnessInput.addEventListener('change', (e) => {
        e.stopPropagation();
        setPlasmaBrightness(e.target?.value ?? brightnessInput.value, { debounce: false, instant: true });
      });
    }
    const brightnessReset = qs('pref-plasma-brightness-reset');
    if (brightnessReset && brightnessReset.dataset.prefBound !== '1') {
      brightnessReset.dataset.prefBound = '1';
      brightnessReset.addEventListener('click', (e) => {
        e.stopPropagation();
        setPlasmaBrightness(DEFAULT_PLASMA_BRIGHTNESS, { debounce: false, instant: true });
      });
    }
    document.querySelectorAll('[data-pref-icon-pack]').forEach((btn) => {
      if (btn.dataset.prefBound === '1') return;
      btn.dataset.prefBound = '1';
      btn.addEventListener('click', (e) => {
        e.stopPropagation();
        setModelIconPack(btn.dataset.prefIconPack);
      });
    });
    document.querySelectorAll('[data-pref-progress-style]').forEach((btn) => {
      if (btn.dataset.prefBound === '1') return;
      btn.dataset.prefBound = '1';
      btn.addEventListener('click', (e) => {
        e.stopPropagation();
        setProgressStyle(btn.dataset.prefProgressStyle);
      });
    });
    document.querySelectorAll('[data-pref-graph-texture]').forEach((btn) => {
      if (btn.dataset?.prefBound === '1' || btn.dataset?.prefGraphTexBound === '1') return;
      if (btn.dataset) {
        btn.dataset.prefBound = '1';
        btn.dataset.prefGraphTexBound = '1';
      }
      btn.addEventListener('click', (e) => {
        e?.stopPropagation?.();
        const val = btn.dataset?.prefGraphTexture ?? btn.getAttribute?.('data-pref-graph-texture');
        setGraphBgTexture(val);
      });
    });
    document.querySelectorAll('[data-pref-ui-scale]').forEach((btn) => {
      if (btn.dataset?.prefBound === '1') return;
      if (btn.dataset) btn.dataset.prefBound = '1';
      btn.addEventListener('click', (e) => {
        e?.stopPropagation?.();
        const val = btn.dataset?.prefUiScale ?? btn.getAttribute?.('data-pref-ui-scale');
        setUIScale(val);
      });
    });
    document.querySelectorAll('[data-pref-mesh-policy]').forEach((el) => {
      if (el.tagName === 'SELECT') {
        bindMeshPolicySelectElement(el);
        return;
      }
      if (el.dataset.prefBound === '1') return;
      el.dataset.prefBound = '1';
      el.addEventListener('click', (e) => {
        e.stopPropagation();
        setMeshPlacementPolicy(el.dataset.prefMeshPolicy);
      });
    });
  }

  // Seed elemental plasma CSS brightness, texture UI, and display scale immediately to avoid flash before hydration
  applyPlasmaBrightnessDOM(readLocalPlasmaBrightness());
  applyUIScaleDOM(readLocalUIScale());
  syncGraphBgTextureUI(readLocalGraphBgTexture());

  N.ui = {
    normalizeModelIconPack,
    normalizeMeshPlacementPolicy,
    normalizeGraphOrientation,
    normalizeProgressStyle,
    normalizeGraphBgTexture,
    normalizePlasmaBrightness,
    normalizeUIScale,
    effectiveMeshPlacementPolicy,
    readLocalModelIconPack,
    readLocalMeshPlacementPolicy,
    readLocalGraphOrientation,
    readLocalProgressStyle,
    readLocalGraphBgTexture,
    readLocalPlasmaBrightness,
    readLocalUIScale,
    getModelIconPack,
    getMeshPlacementPolicy,
    getGraphOrientation,
    getProgressStyle,
    getGraphBgTexture,
    getPlasmaBrightness,
    getUIScale,
    setModelIconPack,
    setMeshPlacementPolicy,
    setGraphOrientation,
    setProgressStyle,
    setGraphBgTexture,
    setPlasmaBrightness,
    setUIScale,
    setPlasmaSliderHue,
    applyPlasmaBrightnessDOM,
    applyUIScaleDOM,
    syncModelIconPackButtons,
    syncGraphOrientationButtons,
    syncProgressStyleButtons,
    syncGraphBgTextureUI,
    syncMeshPlacementPolicyControls,
    syncPlasmaBrightnessControls,
    syncUIScaleButtons,
    bindPrefsControls,
    bindStoreSubscriptions,
    getPrefsEpoch,
    showToast,
    announceMilestone,
    setAuthExpired,
    setOutage,
    syncConnectionBanner,
    renderFederationMesh,
    computeFederationSummary,
    formatPeerDisplayName,
    formatBytesCompact,
    isCredentialErrorText,
    isPeerDegraded,
    isPeerAuthError,
    updateFreshnessUI,
    syncSheetBodyPadding,
    clampPopover,
    closeAllPopovers,
    bindPopovers,
    openConfirmDialog,
    bindConfirmDialog,
    bindTablistKeyboard,
    bindEscapeHandler,
  };
  bindStoreSubscriptions();
})(window);
