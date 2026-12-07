(function (root) {
  const N = (root.__nectere = root.__nectere || {});

  function qs(id) {
    return document.getElementById(id);
  }

  function trim(s, max) {
    const str = String(s || '');
    return str.length > max ? str.slice(0, Math.max(1, max - 1)) + '…' : str;
  }

  function esc(s) {
    return String(s || '').replace(/[&<>"']/g, (c) => ({
      '&': '&amp;',
      '<': '&lt;',
      '>': '&gt;',
      '"': '&quot;',
      "'": '&#39;',
    }[c]));
  }

  function sentenceCase(s) {
    const raw = String(s || '').replace(/[_-]+/g, ' ').trim().toLowerCase();
    return raw ? raw.charAt(0).toUpperCase() + raw.slice(1) : '';
  }

  function formatStatusLabel(status) {
    const map = {
      waiting_deps: 'Waiting',
      waiting_gate: 'Waiting on gate',
      blocked: 'Blocked',
      unclaimed: 'Unclaimed',
      active: 'Active',
      reported: 'In review',
      reviewed: 'Reviewed',
      accepted: 'Accepted',
      rejected: 'Rejected',
      incomplete: 'Incomplete',
      completed: 'Completed',
      cancelled: 'Cancelled',
      cancelling: 'Stopping',
      running: 'Running',
      pending: 'Pending',
      failed: 'Failed',
      skipped: 'Skipped',
      open: 'Open',
      decided: 'Decided',
      deadlocked: 'Deadlocked',
      expired: 'Expired',
      resolved: 'Resolved',
      working: 'Working',
      waiting: 'Waiting',
      killed: 'Removed',
    };
    const key = String(status || '').toLowerCase();
    return map[key] || sentenceCase(status);
  }

  function formatActionLabel(action) {
    if (!action) return 'Commitment';
    const map = {
      task_created: 'Task created',
      task_claimed: 'Task claimed',
      work_reported: 'Work reported',
      witness_review: 'Witness review',
      task_accepted: 'Task accepted',
      task_rejected: 'Task rejected',
      task_incomplete: 'Task incomplete',
      accord_opened: 'Accord opened',
      accord_proposed: 'Option proposed',
      accord_voted: 'Vote cast',
      accord_sealed_voted: 'Sealed vote',
      accord_vetoed: 'Veto cast',
      accord_resolved: 'Accord decided',
      model_switched: 'Model switched',
      model_cascaded: 'Quota fallback',
      member_killed: 'Member removed',
      member_spawned: 'Member joined',
      swarm_completed: 'Swarm completed',
      swarm_cancelled: 'Swarm cancelled',
    };
    return map[String(action).toLowerCase()] || sentenceCase(action);
  }

  function formatShortTime(ts) {
    if (!ts) return '';
    const d = new Date(ts);
    if (!Number.isNaN(d.getTime())) {
      const hh = String(d.getHours()).padStart(2, '0');
      const mm = String(d.getMinutes()).padStart(2, '0');
      const ss = String(d.getSeconds()).padStart(2, '0');
      return `${hh}:${mm}:${ss}`;
    }
    const s = String(ts);
    return s.length >= 19 ? s.slice(11, 19) : s;
  }

  function formatDateTime(ts) {
    if (!ts) return '—';
    const d = new Date(ts);
    if (!Number.isNaN(d.getTime())) {
      return d.toISOString().slice(0, 19).replace('T', ' ') + ' UTC';
    }
    const s = String(ts);
    return s.length >= 19 ? s.slice(0, 19).replace('T', ' ') + ' UTC' : s;
  }

  function formatDurationMs(ms) {
    const sec = Math.max(0, Math.floor(Number(ms || 0) / 1000));
    if (sec < 60) return `${sec}s`;
    const min = Math.floor(sec / 60);
    const remS = sec % 60;
    if (min < 60) return `${min}m ${String(remS).padStart(2, '0')}s`;
    const hr = Math.floor(min / 60);
    const remM = min % 60;
    return `${hr}h ${String(remM).padStart(2, '0')}m`;
  }

  function elapsedBetween(startTs, endTs) {
    if (!startTs) return '';
    const s = Date.parse(startTs);
    if (Number.isNaN(s)) return '';
    const e = endTs ? Date.parse(endTs) : Date.now();
    if (Number.isNaN(e)) return '';
    return formatDurationMs(e - s);
  }

  function formatRelativeAge(epochMs) {
    if (!epochMs) return 'Connecting…';
    const sec = Math.max(0, Math.floor((Date.now() - epochMs) / 1000));
    if (sec < 3) return 'Live';
    if (sec < 60) return `${sec}s ago`;
    const min = Math.floor(sec / 60);
    return `${min}m ago`;
  }

  function formatTokens(n) {
    const num = Number(n || 0);
    if (num >= 1_000_000) return `${(num / 1_000_000).toFixed(num >= 10_000_000 ? 1 : 2)}M`;
    if (num >= 1_000) return `${(num / 1_000).toFixed(num >= 100_000 ? 0 : 1)}k`;
    return String(num);
  }

  function shortModelLabel(label) {
    return String(label || 'Default')
      .replace(/^Gemini\s+(?:4\s+)?/i, '')
      .replace(/^Claude\s+/i, '')
      .trim();
  }

  function shortWorkspaceName(uri) {
    const clean = String(uri || '').replace(/^file:\/\//, '').replace(/\/+$/, '');
    if (!clean) return 'Inherited';
    const parts = clean.split('/').filter(Boolean);
    return parts.slice(-2).join('/') || clean;
  }

  // Strip local filesystem prefixes and stack frames before rendering errors in UI chrome.
  function redactPaths(text) {
    const raw = String(text || '').split('\n').filter((line) => !/^\s+(at\s+|\S+\.go:\d+)/.test(line)).join('\n');
    return raw
      .replace(/file:\/\/\/[^\s'",)]+/g, (m) => shortWorkspaceName(m))
      .replace(/(?:\/home|\/Users)\/[^/\s'",)]+(?:\/[^\s'",):]+)*/g, (m) => {
        const segs = m.split('/').filter(Boolean);
        return segs.length > 2 ? `…/${segs.slice(-2).join('/')}` : '…';
      })
      .trim();
  }

  function highlightMentions(escapedText) {
    return escapedText.replace(/(^|\s)(@[a-zA-Z0-9_-]+)/g, '$1<span class="mention">$2</span>');
  }

  function hasBlockingDissent(task) {
    return (task?.reviews || []).some((r) => (typeof r.dissent === 'boolean' ? r.dissent : String(r.verdict || '').toLowerCase() === 'dissent'));
  }

  function taskBucket(task, hasPendingAttn) {
    if (!task) return 'pending';
    const st = String(task.status || '').toLowerCase();
    if (st === 'rejected') return 'failed';
    if ((st === 'reported' || st === 'reviewed') && hasBlockingDissent(task)) return 'failed';
    if (st === 'blocked' || st === 'incomplete' || hasPendingAttn) return 'blocked';
    if (st === 'active') return 'running';
    if (st === 'reported' || st === 'reviewed' || st === 'waiting_gate') return 'waiting';
    if (st === 'accepted') return 'ok';
    return 'pending';
  }

  function accordBucket(accord) {
    const ph = String(accord?.phase || 'open').toLowerCase();
    if (ph === 'decided' || ph === 'resolved') return 'ok';
    if (ph === 'deadlocked' || ph === 'expired' || ph === 'failed') return 'failed';
    return 'waiting';
  }

  function dagNodeBucket(nr) {
    const st = String(nr?.status || 'pending').toLowerCase();
    const out = String(nr?.outcome || '').toLowerCase();
    if (st === 'failed' || (st === 'completed' && out === 'rejected')) return 'failed';
    if (st === 'completed' && out === 'incomplete') return 'blocked';
    if (st === 'completed') return 'ok';
    if (st === 'running') return 'running';
    if (st === 'skipped') return 'skipped';
    if (st === 'cancelled' || st === 'cancelling') return 'cancelled';
    return 'pending';
  }

  function glyphIdForBucket(bucket, opts = {}) {
    if (opts.cluster) return 'g-cluster';
    if (opts.sealed && bucket === 'waiting') return 'g-lock';
    switch (bucket) {
      case 'running': return 'g-running';
      case 'ok': return 'g-ok';
      case 'waiting': return 'g-waiting';
      case 'blocked': return 'g-warn';
      case 'failed': return 'g-err';
      case 'skipped': return 'g-skipped';
      case 'cancelled': return 'g-cancelled';
      default: return 'g-pending';
    }
  }

  function toneForBucket(bucket, opts = {}) {
    if (opts.sealed && bucket === 'waiting') return 'tone-sealed';
    if (opts.accord && bucket === 'waiting') return 'tone-warn';
    switch (bucket) {
      case 'running':
      case 'waiting': return 'tone-info';
      case 'ok': return 'tone-ok';
      case 'blocked': return 'tone-warn';
      case 'failed': return 'tone-err';
      default: return 'tone-muted';
    }
  }

  function pillClassForBucket(bucket, opts = {}) {
    if (opts.sealed && bucket === 'waiting') return 'pill-sealed';
    if (opts.accord && bucket === 'waiting') return 'pill-warn';
    switch (bucket) {
      case 'running':
      case 'waiting': return 'pill-info';
      case 'ok': return 'pill-ok';
      case 'blocked': return 'pill-warn';
      case 'failed': return 'pill-err';
      default: return '';
    }
  }

  // Inline SVG for running glyph so arc rotation & prefers-reduced-motion bypass <use> shadow-DOM limits.
  function glyphHtml(glyphId, toneClass = 'tone-muted', size = 12) {
    if (glyphId === 'g-running') {
      return `<svg class="glyph ${toneClass}" width="${size}" height="${size}" viewBox="0 0 12 12" aria-hidden="true">` +
        `<circle cx="6" cy="6" r="4.1" fill="none" stroke="currentColor" stroke-width="1.35" opacity="0.24"/>` +
        `<path class="glyph-spinner-arc" d="M6 1.9A4.1 4.1 0 1 1 2.2 7.5" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round"/>` +
        `<circle class="glyph-spinner-static" cx="6" cy="6" r="1.8" fill="currentColor"/>` +
        `</svg>`;
    }
    return `<svg class="glyph ${toneClass}" width="${size}" height="${size}" viewBox="0 0 12 12" aria-hidden="true"><use href="#${esc(glyphId)}"/></svg>`;
  }

  function renderTokenPopover(btnEl, popEl, usage, rowHeading) {
    if (!btnEl || !popEl) return;
    const t = usage?.total;
    const sum = (t?.input_tokens || 0) + (t?.output_tokens || 0);
    if (!t || (!sum && !t.cache_read_tokens && !t.model_calls)) {
      btnEl.classList.add('hidden');
      popEl.classList.add('hidden');
      popEl.innerHTML = '';
      return;
    }
    const labelTotal = formatTokens((t.input_tokens || 0) + (t.cache_read_tokens || 0) + (t.output_tokens || 0));
    btnEl.textContent = `${labelTotal} tok${usage.partial ? '…' : ''}`;
    btnEl.title = 'Inspect token breakdown';
    btnEl.classList.remove('hidden');

    const parts = [
      `<span><strong>${esc(formatTokens(t.input_tokens))}</strong> in</span>`,
      `<span><strong class="tone-ok">${esc(formatTokens(t.cache_read_tokens))}</strong> cache</span>`,
      `<span><strong>${esc(formatTokens(t.output_tokens))}</strong> out</span>`,
    ];
    if (t.thinking_tokens) parts.push(`<span><strong>${esc(formatTokens(t.thinking_tokens))}</strong> think</span>`);

    const rows = usage.breakdown || [];
    const tableHtml = rows.length ? `
      <div class="token-table tnum">
        <div class="token-th">${esc(rowHeading)}</div>
        <div class="token-th">In</div>
        <div class="token-th">Cache</div>
        <div class="token-th">Out</div>
        ${rows.map((r) => `
          <div class="token-td-name" title="${esc(r.label)}">${esc(r.label)}</div>
          <div class="token-td-num">${esc(formatTokens(r.input_tokens))}</div>
          <div class="token-td-num cache">${esc(formatTokens(r.cache_read_tokens))}</div>
          <div class="token-td-num">${esc(formatTokens(r.output_tokens))}</div>
        `).join('')}
      </div>
    ` : '';

    popEl.innerHTML = `
      <div class="token-totals tnum">${parts.join('')}</div>
      <div class="muted-text tnum" style="margin-bottom:${rows.length ? 8 : 0}px;">
        ${esc(t.model_calls || 0)} call${t.model_calls === 1 ? '' : 's'} · ${esc(usage.conversations || 0)} chat${usage.conversations === 1 ? '' : 's'}${usage.partial ? ' · partial' : ''}
      </div>
      ${tableHtml}
    `;
  }

  N.fmt = {
    qs,
    trim,
    esc,
    sentenceCase,
    formatStatusLabel,
    formatActionLabel,
    formatShortTime,
    formatDateTime,
    formatDurationMs,
    elapsedBetween,
    formatRelativeAge,
    formatTokens,
    shortModelLabel,
    shortWorkspaceName,
    redactPaths,
    highlightMentions,
    hasBlockingDissent,
    taskBucket,
    accordBucket,
    dagNodeBucket,
    glyphIdForBucket,
    toneForBucket,
    pillClassForBucket,
    glyphHtml,
    renderTokenPopover,
  };
})(window);
