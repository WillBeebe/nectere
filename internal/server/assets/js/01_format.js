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

  const ELEMENT_MODEL_MAP = Object.freeze({
    h: Object.freeze({ key: 'h', tone: 'h', symbol: 'H', atomicNum: 1, name: 'Hydrogen' }),
    he: Object.freeze({ key: 'he', tone: 'ne', symbol: 'He', atomicNum: 2, name: 'Helium' }),
    li: Object.freeze({ key: 'li', tone: 'h', symbol: 'Li', atomicNum: 3, name: 'Lithium' }),
    b: Object.freeze({ key: 'b', tone: 'c', symbol: 'B', atomicNum: 5, name: 'Boron' }),
    c: Object.freeze({ key: 'c', tone: 'c', symbol: 'C', atomicNum: 6, name: 'Carbon' }),
    ne: Object.freeze({ key: 'ne', tone: 'ne', symbol: 'Ne', atomicNum: 10, name: 'Neon' }),
    si: Object.freeze({ key: 'si', tone: 'c', symbol: 'Si', atomicNum: 14, name: 'Silicon' }),
    ar: Object.freeze({ key: 'ar', tone: 'ar', symbol: 'Ar', atomicNum: 18, name: 'Argon' }),
    ti: Object.freeze({ key: 'ti', tone: 'ar', symbol: 'Ti', atomicNum: 22, name: 'Titanium' }),
    ga: Object.freeze({ key: 'ga', tone: 'ar', symbol: 'Ga', atomicNum: 31, name: 'Gallium' }),
    kr: Object.freeze({ key: 'kr', tone: 'ne', symbol: 'Kr', atomicNum: 36, name: 'Krypton' }),
    xe: Object.freeze({ key: 'xe', tone: 'ne', symbol: 'Xe', atomicNum: 54, name: 'Xenon' }),
    'flash-lite': Object.freeze({ key: 'flash-next', tone: 'lite', symbol: '⚡', atomicNum: '', name: 'Flash Lite' }),
    pro: Object.freeze({ key: 'pro', tone: 'pro', symbol: '✦', atomicNum: '', name: 'Pro' }),
    'flash-next': Object.freeze({ key: 'flash-next', tone: 'flash', symbol: '⚡', atomicNum: '', name: 'Flash' }),
  });

  function isDefaultModelPlaceholderText(s) {
    const lower = String(s || '').trim().toLowerCase();
    return !lower || lower === 'default' || lower === 'default model' || lower === 'agent default' || lower === 'unknown';
  }

  function resolveDisplayFromModelObject(model, models) {
    const modelList = Array.isArray(models) ? models : N.state?.models;
    const meta = resolveModelMeta(modelList, model.model_enum, model.model_label || model.label, model.bucket_id);
    const candidates = [
      model.model_label,
      model.label,
      meta?.label,
      model.model_requested,
      model.model,
      model.resolved_model,
    ];
    for (const c of candidates) {
      const s = String(c || '').trim();
      if (isDefaultModelPlaceholderText(s)) continue;
      if (s.toLowerCase().startsWith('model_placeholder_')) continue;
      return s;
    }
    const rawEnum = String(model.model_enum || '').trim();
    if (rawEnum && !rawEnum.toLowerCase().startsWith('model_placeholder_')) {
      return rawEnum;
    }
    return '';
  }

  function compactModelTag(model, models) {
    const modelList = Array.isArray(models) ? models : N.state?.models;
    if (model && typeof model === 'object') {
      model = resolveDisplayFromModelObject(model, modelList);
    }
    const raw = String(model || '').trim();
    if (isDefaultModelPlaceholderText(raw)) {
      return '';
    }
    const lower = raw.toLowerCase();
    if (lower.startsWith('model_placeholder_')) {
      const meta = resolveModelMeta(modelList, raw, '');
      return meta?.label ? compactModelTag(meta.label, modelList) : '';
    }
    const norm = lower.replace(/[_-]+/g, ' ');
    if (/\bopus\b/.test(norm)) return 'opus';
    if (/\bsonnet\b/.test(norm)) return 'sonnet';
    if (/\bhydrogen\b|\bhydro\b/.test(norm)) return 'hydro';
    if (/\bneon\b/.test(norm)) return 'neon';
    if (/\b(?:flash\s*)?lite\b/.test(norm)) return 'lite';
    if (/\bflash\b/.test(norm)) return 'flash';
    if (/\bpro\b/.test(norm)) return 'pro';
    const short = shortModelLabel(raw).replace(/\s*\([^)]*\)\s*/g, ' ').replace(/\s+/g, ' ').trim();
    if (!short || short.toLowerCase() === 'default') return '';
    return short.length > 7 ? trim(short, 7) : short;
  }

  function matchElementModelEntry(fullLabel, enumHint) {
    const norm = String(fullLabel || '').toLowerCase().replace(/[_-]+/g, ' ').trim();
    const enumNorm = String(enumHint || '').toLowerCase().replace(/[_-]+/g, ' ').trim();
    const hay = `${norm} ${enumNorm}`.trim();
    if (!hay) return null;

    // 3P / non-Google markers always map to 3p text-pill fallback.
    if (/\b(?:claude|opus|sonnet|haiku|anthropic|openai|gpt|codex|llama|mistral|qwen|deepseek|grok|3p)\b/.test(hay) ||
        /\b(?:o1|o3|o4)(?:-|\b)/.test(hay)) {
      return { key: '3p', tone: '3p', symbol: '', atomicNum: '' };
    }

    if (/\bflash\s*lite\b|\blite\b/.test(hay)) return ELEMENT_MODEL_MAP['flash-lite'];
    if (/\bpro\b/.test(hay)) return ELEMENT_MODEL_MAP.pro;
    if (/\bflash\b/.test(hay)) return ELEMENT_MODEL_MAP['flash-next'];

    // Strip tier/version suffixes so exact elemental symbols (e.g. "H", "Ne", "Ti") match cleanly
    // without false positives from "(High)" or "Gemini 4".
    const stem = norm
      .replace(/\s*\([^)]*\)\s*/g, ' ')
      .replace(/\b(?:low|medium|med|high|xhigh|max|highest)\b/g, ' ')
      .replace(/\bgemini\b/g, ' ')
      .replace(/\b\d+(?:\.\d+)?\b/g, ' ')
      .replace(/\s+/g, ' ')
      .trim();

    if (/\bhydrogen\b|\bhydro\b/.test(hay) || stem === 'h') return ELEMENT_MODEL_MAP.h;
    if (/\bneon\b/.test(hay) || stem === 'ne') return ELEMENT_MODEL_MAP.ne;
    if (/\bcarbon\b/.test(hay) || stem === 'c') return ELEMENT_MODEL_MAP.c;
    if (/\bargon\b/.test(hay) || stem === 'ar') return ELEMENT_MODEL_MAP.ar;
    if (/\bhelium\b/.test(hay) || stem === 'he') return ELEMENT_MODEL_MAP.he;
    if (/\blithium\b/.test(hay) || stem === 'li') return ELEMENT_MODEL_MAP.li;
    if (/\bboron\b/.test(hay) || stem === 'b') return ELEMENT_MODEL_MAP.b;
    if (/\bsilicon\b/.test(hay) || stem === 'si') return ELEMENT_MODEL_MAP.si;
    if (/\btitanium\b/.test(hay) || stem === 'ti') return ELEMENT_MODEL_MAP.ti;
    if (/\bgallium\b/.test(hay) || stem === 'ga') return ELEMENT_MODEL_MAP.ga;
    if (/\bkrypton\b/.test(hay) || stem === 'kr') return ELEMENT_MODEL_MAP.kr;
    if (/\bxenon\b/.test(hay) || stem === 'xe') return ELEMENT_MODEL_MAP.xe;

    return { key: '3p', tone: '3p', symbol: '', atomicNum: '' };
  }

  function resolveModelBadge(modelDisplay, models, pack) {
    const rawPack = String(pack || N.ui?.getModelIconPack?.() || 'elements').trim().toLowerCase();
    const resolvedPack = (rawPack === 'elements' || rawPack === 'physics' || rawPack === 'text') ? rawPack : 'elements';
    const modelList = Array.isArray(models) ? models : N.state?.models;

    let fullLabel = '';
    let enumHint = '';
    if (modelDisplay && typeof modelDisplay === 'object') {
      enumHint = String(modelDisplay.model_enum || '').trim();
      fullLabel = resolveDisplayFromModelObject(modelDisplay, modelList);
    } else {
      const raw = String(modelDisplay || '').trim();
      if (!isDefaultModelPlaceholderText(raw)) {
        if (/^model_placeholder_/i.test(raw)) {
          enumHint = raw;
          const meta = resolveModelMeta(modelList, raw, '');
          fullLabel = (meta?.label && !isDefaultModelPlaceholderText(meta.label)) ? meta.label : '';
        } else {
          const meta = resolveModelMeta(modelList, '', raw);
          enumHint = String(meta?.model_enum || '').trim();
          fullLabel = (meta?.label && !isDefaultModelPlaceholderText(meta.label)) ? meta.label : raw;
        }
      }
    }

    if (!fullLabel) {
      return {
        sig: `${resolvedPack}:::`,
        pack: resolvedPack,
        kind: 'pill',
        key: '',
        tone: '',
        symbol: '',
        atomicNum: '',
        text: '',
        fullLabel: '',
      };
    }

    const spec = matchElementModelEntry(fullLabel, enumHint) || { key: '3p', tone: '3p', symbol: '', atomicNum: '' };
    const key = spec.key || '3p';
    const tone = spec.tone || '3p';
    const symbol = spec.symbol || '';
    const atomicNum = spec.atomicNum ?? '';
    const text = compactModelTag(fullLabel, modelList) || trim(shortModelLabel(fullLabel), 7);

    let kind;
    if (resolvedPack === 'text' || tone === '3p' || !key) {
      kind = 'pill';
    } else if (key === 'pro') {
      kind = 'pro';
    } else if (key === 'flash-next') {
      kind = 'flash-next';
    } else {
      kind = 'element';
    }

    return {
      sig: `${resolvedPack}:${key}:${tone}:${text}`,
      pack: resolvedPack,
      kind,
      key,
      tone,
      symbol,
      atomicNum,
      text,
      fullLabel,
    };
  }

  function shortBucketLabel(bucketId) {
    const raw = String(bucketId || '').trim();
    if (!raw) return '';
    const lower = raw.toLowerCase();
    const map = {
      'gemini-2.5-flash-lite': 'flash-lite',
      'gemini-flash-next': 'flash-next',
      'gemini-2.5-flash': 'flash',
      'claude-dropdown': 'claude',
      'shared-dynamic': 'shared',
    };
    if (map[lower]) return map[lower];
    if (lower.startsWith('unmapped:')) {
      const segs = raw.split(':').filter(Boolean);
      return segs.length > 1 ? segs[segs.length - 1] : 'unmapped';
    }
    if (lower.startsWith('cluster:')) return 'cluster';
    return raw;
  }

  function hasKnownQuota(m) {
    if (!m || typeof m !== 'object') return false;
    if (m.quota_known === false) return false;
    if (m.quota_known === true) {
      return m.quota_pct === undefined || m.quota_pct === null || Number.isFinite(Number(m.quota_pct));
    }
    return typeof m.quota_pct === 'number' && Number.isFinite(m.quota_pct);
  }

  function formatModelMetaCompact(m) {
    if (!m || typeof m !== 'object') return '';
    const parts = [];
    if (hasKnownQuota(m)) {
      const pct = Math.max(0, Math.min(100, Math.round(Number(m.quota_pct || 0))));
      parts.push(`${pct}%`);
    }
    const bLabel = shortBucketLabel(m.bucket_id);
    const unitUpper = String(m.unit || '').trim().toUpperCase();
    if (bLabel) {
      parts.push(unitUpper === 'WTU' ? `${bLabel} WTU` : bLabel);
    } else if (unitUpper === 'WTU') {
      parts.push('WTU');
    }
    if (m.disabled) {
      parts.push('DISABLED');
    } else if (m.frozen) {
      parts.push('FROZEN');
    } else if (m.verifier_reserve_active) {
      parts.push('40% RES');
    }
    const cong = String(m.congestion_bucket || '').trim().toLowerCase();
    if (!m.congestion_stale && (cong === 'degraded' || cong === 'slow')) {
      parts.push(cong);
    }
    return parts.join(' · ');
  }

  function formatModelOptionLabel(m) {
    if (!m || typeof m !== 'object') return '';
    const base = String(m.label || m.model_enum || '').trim();
    if (!base) return '';
    const meta = formatModelMetaCompact(m);
    return meta ? `${base} [${meta}]` : base;
  }

  function formatModelTooltip(m) {
    if (!m || typeof m !== 'object') return '';
    const parts = [];
    const bucket = String(m.bucket_id || '').trim();
    if (bucket) {
      parts.push(`bucket: ${bucket}`);
    }
    const unitStr = String(m.unit || '').trim();
    if (hasKnownQuota(m)) {
      const pct = Math.max(0, Math.min(100, Math.round(Number(m.quota_pct || 0))));
      parts.push(`quota: ${pct}%${unitStr ? ` ${unitStr}` : ''}`);
    } else if (unitStr) {
      parts.push(`unit: ${unitStr}`);
    }
    const resetRaw = String(m.reset_at || m.reset_time || '').trim();
    if (resetRaw && !resetRaw.startsWith('0001-01-01')) {
      parts.push(`reset: ${formatDateTime(resetRaw)}`);
    }
    const pool = String(m.serving_pool || '').trim();
    const cong = String(m.congestion_bucket || '').trim().toLowerCase();
    if (pool) {
      const congNotes = [];
      if (cong) congNotes.push(cong);
      if (m.congestion_stale) congNotes.push('stale');
      parts.push(congNotes.length ? `pool: ${pool} (${congNotes.join(', ')})` : `pool: ${pool}`);
    } else if (cong) {
      parts.push(`congestion: ${cong}${m.congestion_stale ? ' (stale)' : ''}`);
    }
    const roleTag = String(m.role_tag || '').trim();
    if (roleTag) {
      parts.push(`role: ${roleTag}`);
    }
    if (m.verifier_reserve_active) {
      parts.push('verifier reserve active (40% floor)');
    }
    if (m.frozen) {
      parts.push('frozen');
    }
    if (m.disabled) {
      parts.push('disabled');
    }
    return parts.join(' · ');
  }

  function findModelInfo(models, modelEnum, modelLabel) {
    if (!Array.isArray(models) || !models.length) return null;
    const enumKey = String(modelEnum || '').trim();
    const labelKey = String(modelLabel || '').trim();
    if (enumKey) {
      const byEnum = models.find((m) => m && m.model_enum === enumKey);
      if (byEnum) return byEnum;
    }
    if (labelKey) {
      const byLabel = models.find((m) => m && m.label === labelKey);
      if (byLabel) return byLabel;
      const lower = labelKey.toLowerCase();
      const byCi = models.find((m) => {
        if (!m) return false;
        if (String(m.label || '').toLowerCase() === lower) return true;
        if (String(m.model_enum || '').toLowerCase() === lower) return true;
        return Array.isArray(m.alias_hints) && m.alias_hints.some((a) => String(a || '').toLowerCase() === lower);
      });
      if (byCi) return byCi;
    }
    return null;
  }

  function resolveModelMeta(models, modelEnum, modelLabel, bucketId) {
    const matched = findModelInfo(models, modelEnum, modelLabel);
    const cleanBucket = String(bucketId || '').trim();
    if (matched) {
      return cleanBucket && !matched.bucket_id ? { ...matched, bucket_id: cleanBucket } : matched;
    }
    if (cleanBucket) {
      return {
        label: String(modelLabel || '').trim(),
        model_enum: String(modelEnum || '').trim(),
        bucket_id: cleanBucket,
      };
    }
    return null;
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
      .replace(/(?:\/usr\/local\/google\/home|\/home|\/Users)\/[^/\s'",)]+(?:\/[^\s'",):]+)*/g, (m) => {
        const segs = m.split('/').filter(Boolean);
        return segs.length > 2 ? `…/${segs.slice(-2).join('/')}` : '…';
      })
      .replace(/\/google\/src\/cloud\/[^\s'",):]+/g, (m) => {
        const segs = m.split('/').filter(Boolean);
        return `…/${segs.slice(-2).join('/')}`;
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
    ELEMENT_MODEL_MAP,
    compactModelTag,
    resolveModelBadge,
    shortBucketLabel,
    formatModelMetaCompact,
    formatModelOptionLabel,
    formatModelTooltip,
    findModelInfo,
    resolveModelMeta,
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
