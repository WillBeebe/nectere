(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const { qs } = N.fmt;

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

  let authExpired = false;
  let outageMessage = '';

  function syncConnectionBanner() {
    const banner = qs('connection-banner');
    const text = qs('connection-banner-text');
    const refreshBtn = qs('btn-refresh-creds');
    const retryBtn = qs('btn-retry-connection');
    if (!banner || !text) return;

    if (authExpired) {
      text.textContent = 'Session credentials expired. Refresh credentials to resume live updates.';
      refreshBtn?.classList.remove('hidden');
      retryBtn?.classList.add('hidden');
      banner.classList.remove('hidden');
      return;
    }
    if (outageMessage) {
      text.textContent = outageMessage;
      refreshBtn?.classList.add('hidden');
      retryBtn?.classList.remove('hidden');
      banner.classList.remove('hidden');
      return;
    }
    banner.classList.add('hidden');
  }

  function setAuthExpired(expired) {
    authExpired = Boolean(expired);
    if (authExpired) updateFreshnessUI();
    syncConnectionBanner();
  }

  function setOutage(msg) {
    outageMessage = msg ? N.fmt.redactPaths(msg) : '';
    syncConnectionBanner();
  }

  function updateFreshnessUI() {
    const btn = qs('freshness-btn');
    const dot = qs('freshness-dot');
    const lbl = qs('freshness-label');
    if (!btn || !dot || !lbl || !N.state) return;

    const st = N.state;
    if (authExpired) {
      btn.className = 'freshness-btn is-err';
      dot.className = 'status-dot err';
      lbl.textContent = 'Session expired';
      btn.title = 'Click to view status or refresh credentials';
      return;
    }
    if (st.consecutiveErrors >= 2) {
      btn.className = 'freshness-btn is-err';
      dot.className = 'status-dot err';
      lbl.textContent = 'Reconnecting…';
      btn.title = 'Sidecar unreachable — click to retry';
      return;
    }
    if (st.consecutiveErrors === 1) {
      btn.className = 'freshness-btn is-warn';
      dot.className = 'status-dot warn';
      lbl.textContent = 'Reconnecting…';
      btn.title = 'Transient sync retry in progress';
      return;
    }
    if (st.health && !st.health.ls_connected) {
      btn.className = 'freshness-btn is-warn';
      dot.className = 'status-dot warn';
      lbl.textContent = 'LS offline';
      btn.title = 'Language Server unavailable — showing last-known state';
      return;
    }
    if (st.lastSyncAt) {
      btn.className = 'freshness-btn';
      dot.className = 'status-dot ok';
      lbl.textContent = st.streamMode === 'sse' ? 'Live' : N.fmt.formatRelativeAge(st.lastSyncAt);
      btn.title = st.streamMode === 'sse'
        ? 'Connected via live stream — click for status or sync'
        : `Updated ${N.fmt.formatRelativeAge(st.lastSyncAt)} — click to sync`;
      return;
    }
    btn.className = 'freshness-btn';
    dot.className = 'status-dot muted';
    lbl.textContent = 'Connecting…';
    btn.title = 'Connecting to Nectere sidecar';
  }

  function syncSheetBodyPadding() {
    const app = document.querySelector('.app');
    if (!app) return;
    const swOpen = qs('tab-swarm')?.classList.contains('active') && !qs('sw-inspector-panel')?.classList.contains('hidden');
    const dagOpen = qs('tab-run')?.classList.contains('active') && !qs('dag-inspector-panel')?.classList.contains('hidden');
    const isNarrow = window.innerWidth < 900;
    app.classList.toggle('has-sheet', Boolean(isNarrow && (swOpen || dagOpen)));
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
    { btn: 'btn-dag-runs-toggle', panel: 'dag-runs-popover' },
    { btn: 'btn-dag-more', panel: 'dag-more-menu' },
    { btn: 'btn-dag-tokens', panel: 'dag-tokens-popover' },
    { btn: 'btn-pipeline-picker', panel: 'pipeline-picker-popover' },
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

  N.ui = {
    showToast,
    announceMilestone,
    setAuthExpired,
    setOutage,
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
})(window);
