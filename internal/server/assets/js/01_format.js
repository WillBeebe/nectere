(function (root) {
  const N = (root.__nectere = root.__nectere || {});

  const qs = (id) => document.getElementById(id);
  const pad2 = (n) => String(n).padStart(2, '0');
  const ESC_HTML = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' };
  const esc = (s) => String(s || '').replace(/[&<>"']/g, (c) => ESC_HTML[c]);
  const trim = (s, max) => {
    const str = String(s || '');
    return str.length > max ? str.slice(0, Math.max(1, max - 1)) + '…' : str;
  };
  const sentenceCase = (s) => {
    const raw = String(s || '').replace(/[_-]+/g, ' ').trim().toLowerCase();
    return raw ? raw.charAt(0).toUpperCase() + raw.slice(1) : '';
  };

  // Only labels that differ from sentenceCase(...) need explicit overrides.
  const STATUS_OVERRIDES = {
    waiting_deps: 'Waiting', waiting_gate: 'Waiting on gate', waiting_hold: 'On hold',
    reported: 'In review', cancelling: 'Stopping', killed: 'Removed',
    skipped: 'Skipped', cancelled: 'Cancelled', superseded: 'Superseded', bypassed: 'Bypassed',
  };
  const GHOST_TASK_STATUSES = new Set(['skipped', 'cancelled', 'superseded', 'bypassed']);
  const isGhostTaskStatus = (status) => {
    const raw = (status && typeof status === 'object') ? status.status : status;
    return GHOST_TASK_STATUSES.has(String(raw || '').trim().toLowerCase());
  };
  const ACTION_OVERRIDES = {
    accord_proposed: 'Option proposed', accord_voted: 'Vote cast', accord_sealed_voted: 'Sealed vote',
    accord_vetoed: 'Veto cast', accord_resolved: 'Accord decided', model_cascaded: 'Quota fallback',
    member_killed: 'Member removed', member_spawned: 'Member joined',
  };
  const formatStatusLabel = (s) => STATUS_OVERRIDES[String(s || '').toLowerCase()] || sentenceCase(s);
  const formatActionLabel = (a) => !a ? 'Commitment' : (ACTION_OVERRIDES[String(a).toLowerCase()] || sentenceCase(a));

  function formatShortTime(ts) {
    if (!ts) return '';
    const d = new Date(ts);
    if (!Number.isNaN(d.getTime())) return [d.getHours(), d.getMinutes(), d.getSeconds()].map(pad2).join(':');
    const s = String(ts);
    return s.length >= 19 ? s.slice(11, 19) : s;
  }
  function formatDateTime(ts) {
    if (!ts) return '—';
    const d = new Date(ts);
    const iso = !Number.isNaN(d.getTime()) ? d.toISOString() : String(ts);
    return iso.length >= 19 ? `${iso.slice(0, 19).replace('T', ' ')} UTC` : iso;
  }
  function formatDurationMs(ms) {
    const sec = Math.max(0, Math.floor(Number(ms || 0) / 1000));
    if (sec < 60) return `${sec}s`;
    const min = Math.floor(sec / 60);
    return min < 60 ? `${min}m ${pad2(sec % 60)}s` : `${Math.floor(min / 60)}h ${pad2(min % 60)}m`;
  }
  function elapsedBetween(startTs, endTs) {
    if (!startTs) return '';
    const s = Date.parse(startTs);
    const e = endTs ? Date.parse(endTs) : Date.now();
    return Number.isNaN(s) || Number.isNaN(e) ? '' : formatDurationMs(e - s);
  }
  function formatRelativeAge(epochMs) {
    if (!epochMs) return 'Connecting…';
    const sec = Math.max(0, Math.floor((Date.now() - epochMs) / 1000));
    return sec < 3 ? 'Live' : sec < 60 ? `${sec}s ago` : `${Math.floor(sec / 60)}m ago`;
  }
  function formatTokens(n) {
    const num = Number(n || 0);
    if (num >= 1_000_000) return `${(num / 1_000_000).toFixed(num >= 10_000_000 ? 1 : 2)}M`;
    return num >= 1_000 ? `${(num / 1_000).toFixed(num >= 100_000 ? 0 : 1)}k` : String(num);
  }
  const shortModelLabel = (label) => String(label || 'Default')
    .replace(/^(?:Gemini|Claude|Anthropic|OpenAI)\s+(?:\d+(?:\.\d+)?\s+)?/i, '').trim();

  // Real Plasma optical emission spectra [primary, secondary, hotCore] + orbital shells.
  const ELEMENT_PLASMA = Object.freeze({
    h:  Object.freeze({ z: 1,  shells: [1],                colors: ['#f43f5e', '#38bdf8', '#ffe4e6'] }),
    he: Object.freeze({ z: 2,  shells: [2],                colors: ['#fbbf24', '#fb923c', '#fef3c7'] }),
    li: Object.freeze({ z: 3,  shells: [2, 1],             colors: ['#e11d48', '#fb7185', '#ffe4e6'] }),
    b:  Object.freeze({ z: 5,  shells: [2, 3],             colors: ['#22c55e', '#4ade80', '#dcfce7'] }),
    c:  Object.freeze({ z: 6,  shells: [2, 4],             colors: ['#2dd4bf', '#38bdf8', '#ccfbf1'] }),
    ne: Object.freeze({ z: 10, shells: [2, 8],             colors: ['#ff5722', '#ff9800', '#fff3c4'] }),
    si: Object.freeze({ z: 14, shells: [2, 8, 4],          colors: ['#93c5fd', '#818cf8', '#eff6ff'] }),
    ar: Object.freeze({ z: 18, shells: [2, 8, 8],          colors: ['#a855f7', '#6366f1', '#f3e8ff'] }),
    ti: Object.freeze({ z: 22, shells: [2, 8, 10, 2],      colors: ['#60a5fa', '#38bdf8', '#f8fafc'] }),
    ga: Object.freeze({ z: 31, shells: [2, 8, 18, 3],      colors: ['#8b5cf6', '#c084fc', '#ede9fe'] }),
    kr: Object.freeze({ z: 36, shells: [2, 8, 18, 8],      colors: ['#34d399', '#c084fc', '#f0fdf4'] }),
    xe: Object.freeze({ z: 54, shells: [2, 8, 18, 18, 8],  colors: ['#818cf8', '#38bdf8', '#eef2ff'] }),
    'pro-next':   Object.freeze({ z: 4, shells: [4], core: 'nova',      colors: ['#f59e0b', '#fde047', '#fffbeb'] }),
    'flash-next': Object.freeze({ z: 5, shells: [5], core: 'bolt',      colors: ['#fb923c', '#fde047', '#fffbeb'] }),
    'flash-lite': Object.freeze({ z: 1, shells: [1], core: 'bolt',      colors: ['#14b8a6', '#5eead4', '#f0fdfa'] }),
    '3p':         Object.freeze({ z: 6, shells: [6], core: 'starburst', colors: ['#e07a5f', '#f4a261', '#fff5eb'] }),
    astra:        Object.freeze({ z: 0, shells: [7], celestial: true,   colors: ['#38bdf8', '#818cf8', '#e0f2fe'] }),
    sol:          Object.freeze({ z: 0, shells: [4], celestial: true,   colors: ['#fbbf24', '#f97316', '#fef9c3'] }),
    terra:        Object.freeze({ z: 0, shells: [1], celestial: true,   colors: ['#3b82f6', '#2dd4bf', '#e0f2fe'] }),
    luna:         Object.freeze({ z: 0, shells: [1], celestial: true,   colors: ['#94a3b8', '#7dd3fc', '#f8fafc'] }),
    octagram:     Object.freeze({ z: 0, shells: [8], cathedral: true,   colors: ['#a855f7', '#facc15', '#fef3c7'] }),
    opus:         Object.freeze({ z: 0, shells: [12], cathedral: true,  colors: ['#f97316', '#fbbf24', '#fef3c7'] }),
    lancet:       Object.freeze({ z: 0, shells: [6], cathedral: true,   colors: ['#f472b6', '#c084fc', '#fdf2f8'] }),
    sonnet:       Object.freeze({ z: 0, shells: [3], cathedral: true,   colors: ['#fb923c', '#fdba74', '#fff7ed'] }),
    haiku:        Object.freeze({ z: 0, shells: [3], cathedral: true,   colors: ['#2dd4bf', '#a7f3d0', '#ccfbf1'] }),
  });
  const ELEMENT_MODEL_MAP = Object.freeze(Object.assign(
    Object.fromEntries(
      Object.entries(ELEMENT_PLASMA)
        .filter(([k]) => /^[a-z]{1,2}$/.test(k))
        .map(([k, p]) => [k, Object.freeze({ key: k, tone: k, symbol: k[0].toUpperCase() + k.slice(1), atomicNum: p.z })])
    ),
    {
      'flash-lite': Object.freeze({ key: 'flash-next', tone: 'lite',  symbol: '⚡', atomicNum: '' }),
      'flash-next': Object.freeze({ key: 'flash-next', tone: 'flash', symbol: '⚡', atomicNum: '' }),
      flash:        Object.freeze({ key: 'flash-next', tone: 'flash', symbol: '⚡', atomicNum: '' }),
      'pro-next':   Object.freeze({ key: 'pro-next',   tone: 'pro',   symbol: '✦', atomicNum: '' }),
      'pro-max':    Object.freeze({ key: 'pro-next',   tone: 'pro',   symbol: '✦', atomicNum: '' }),
      pro:          Object.freeze({ key: 'pro-next',   tone: 'pro',   symbol: '✦', atomicNum: '' }),
      astra:        Object.freeze({ key: 'astra',      tone: 'astra', symbol: '✧', atomicNum: '' }),
      sol:          Object.freeze({ key: 'sol',        tone: 'sol',   symbol: '☉', atomicNum: '' }),
      terra:        Object.freeze({ key: 'terra',      tone: 'terra', symbol: '⊕', atomicNum: '' }),
      luna:         Object.freeze({ key: 'luna',       tone: 'luna',     symbol: '☾',  atomicNum: '' }),
      octagram:     Object.freeze({ key: 'octagram',   tone: 'octagram', symbol: 'Oc', atomicNum: '' }),
      opus:         Object.freeze({ key: 'opus',       tone: 'opus',     symbol: 'Op', atomicNum: '' }),
      lancet:       Object.freeze({ key: 'lancet',     tone: 'lancet',   symbol: 'La', atomicNum: '' }),
      sonnet:       Object.freeze({ key: 'sonnet',     tone: 'sonnet',   symbol: 'So', atomicNum: '' }),
      haiku:        Object.freeze({ key: 'haiku',      tone: 'haiku',    symbol: 'Ha', atomicNum: '' }),
    }
  ));
  const TIER_TOKEN_RE = /^(?:low|medium|med|high|xhigh|max|highest)$/i;
  const ACRONYM_TOKENS = new Set(['gpt', 'ai', 'v2', 'v3']);
  function humanizeModelEnum(raw) {
    const clean = String(raw || '').trim();
    if (!clean) return '';
    const words = clean.replace(/^model_/i, '').replace(/[_-]+/g, ' ').trim().split(/\s+/).filter(Boolean);
    if (!words.length) return '';
    const last = words.length > 1 ? words[words.length - 1].toLowerCase() : '';
    const hasTier = TIER_TOKEN_RE.test(last);
    const body = (hasTier ? words.slice(0, -1) : words).map((w) => {
      const lo = w.toLowerCase();
      if (ACRONYM_TOKENS.has(lo)) return lo.toUpperCase();
      if (/^\d+(?:\.\d+)?$/.test(w)) return w;
      return lo.charAt(0).toUpperCase() + lo.slice(1);
    });
    if (!body.length) return clean;
    if (!hasTier) return body.join(' ');
    const tierLabel = last === 'xhigh' ? 'XHigh' : last === 'med' ? 'Medium' : last.charAt(0).toUpperCase() + last.slice(1);
    return `${body.join(' ')} (${tierLabel})`;
  }
  const COMPACT_TAG_RULES = [
    [/\bastra\b/, 'astra'], [/\bsol\b/, 'sol'], [/\bterra\b/, 'terra'], [/\bluna\b/, 'luna'],
    [/\b(?:flash\s*)?lite\b/, 'lite'], [/\bflash\b/, 'flash'], [/\bpro\s*max\b/, 'pro-max'],
    [/\bpro\b/, 'pro'], [/\bopus\b/, 'opus'], [/\bsonnet\b/, 'sonnet'], [/\bhaiku\b/, 'haiku'], [/\bcodex\b/, 'codex'],
  ];
  const CELESTIAL_MATCH_RULES = [
    [/\bastra\b/, 'astra'],
    [/\bsol\b/, 'sol'],
    [/\bterra\b/, 'terra'],
    [/\bluna\b/, 'luna'],
  ];
  const CATHEDRAL_MATCH_RULES = [
    [/\bopus\b/, 'opus'],
    [/\bsonnet\b/, 'sonnet'],
    [/\bhaiku\b/, 'haiku'],
  ];
  const ICON_KEY_CANONICAL = Object.freeze({
    'star-rose': 'octagram',
    rose: 'opus',
    trefoil: 'sonnet',
    oculus: 'haiku',
  });
  const TIER_MATCH_RULES = [
    [/\b(?:flash\s*)?lite\b|\btrivial\b/, 'flash-lite'],
    [/\bpro\s*(?:max|next|high|ultra)?\b|\bcritical\b/, 'pro-next'],
    [/\bflash(?:\s*(?:next|high|standard))?\b|\bstandard\b/, 'flash-next'],
  ];
  const THIRD_PARTY_SYMBOLS = [
    [/\bopus\b/, 'Op'], [/\bsonnet\b/, 'So'], [/\bhaiku\b/, 'Ha'], [/\bclaude\b|\banthropic\b/, 'Cl'],
    [/\bcodex\b/, 'Cx'], [/\bgpt\b|\bopenai\b|\bo[134](?:-|\b)/, 'GP'], [/\bllama\b/, 'Ll'],
    [/\bmistral\b/, 'Mi'], [/\bqwen\b/, 'Qw'], [/\bdeepseek\b/, 'DS'], [/\bgrok\b/, 'Gk'],
  ];
  const PALETTE_KEYS = ['ti', 'kr', 'ar', 'xe', 'c', 'b', 'si', 'ga', 'he', 'li', 'h', 'ne'];
  const BUCKET_STYLES = {
    running: ['g-running', 'tone-info', 'pill-info'], ok: ['g-ok', 'tone-ok', 'pill-ok'],
    waiting: ['g-waiting', 'tone-info', 'pill-info'],
    waiting_hold: ['g-hold', 'tone-muted', 'pill-hold'], hold: ['g-hold', 'tone-muted', 'pill-hold'],
    blocked: ['g-warn', 'tone-warn', 'pill-warn'], failed: ['g-err', 'tone-err', 'pill-err'],
    skipped: ['g-skipped', 'tone-muted', 'pill-skipped'],
    cancelled: ['g-cancelled', 'tone-muted', 'pill-cancelled'],
    superseded: ['g-superseded', 'tone-superseded', 'pill-superseded'],
    bypassed: ['g-skipped', 'tone-muted', 'pill-bypassed'],
    pending: ['g-pending', 'tone-muted', ''],
  };

  const normTokens = (s) => String(s || '').toLowerCase().replace(/[_-]+/g, ' ').trim();
  const canonicalIconKey = (raw) => {
    const k = String(raw || '').trim().toLowerCase();
    if (!k) return '';
    const mapped = ICON_KEY_CANONICAL[k] || k;
    return ELEMENT_MODEL_MAP[mapped] ? mapped : '';
  };
  let modelIconAliases = Object.create(null);
  function getModelIconAliases() { return Object.assign({}, modelIconAliases); }
  function setModelIconAliases(map) {
    const next = Object.create(null);
    if (map && typeof map === 'object') {
      for (const [k, v] of Object.entries(map)) {
        const alias = normTokens(k).replace(/[^a-z0-9]+/g, '');
        const target = canonicalIconKey(v);
        if (alias && target) next[alias] = target;
      }
    }
    modelIconAliases = next;
    return getModelIconAliases();
  }
  function resolveGyroKey(badge) {
    if (!badge || typeof badge !== 'object') return '';
    const base = (badge.key === 'flash-next' && badge.tone === 'lite') ? 'flash-lite' : String(badge.key || '').trim();
    if (!base) return '';
    return badge.isNext ? `${base}:next` : base;
  }
  const isDefaultModelText = (s) => /^(?:|default(?: model)?|agent default|unknown)$/i.test(String(s || '').trim());
  const threePill = (hay) => {
    const s = String(hay || '');
    for (const [re, sym] of THIRD_PARTY_SYMBOLS) {
      if (re.test(s)) return { key: '3p', tone: '3p', symbol: sym, atomicNum: '' };
    }
    return { key: '3p', tone: '3p', symbol: '3P', atomicNum: '' };
  };
  const stemOfLabel = (norm) => norm.replace(/\s*\([^)]*\)\s*/g, ' ')
    .replace(/\b(?:low|medium|med|high|xhigh|max|highest|next|gemini|claude|anthropic|openai|google|model)\b/g, ' ')
    .replace(/\b\d+(?:\.\d+)?\b/g, ' ').replace(/\s+/g, ' ').trim();
  function deriveModelSymbol(stem) {
    const parts = String(stem || '').trim().split(/\s+/).filter(Boolean);
    if (!parts.length) return '3P';
    if (parts.length >= 2) return (parts[0][0] + parts[1][0]).toUpperCase();
    const w = parts[0];
    return w.length >= 2 ? w[0].toUpperCase() + w[1].toLowerCase() : w.toUpperCase();
  }
  function hashPaletteKey(stem) {
    let h = 2166136261;
    for (let i = 0; i < stem.length; i += 1) h = Math.imul(h ^ stem.charCodeAt(i), 16777619) >>> 0;
    return PALETTE_KEYS[h % PALETTE_KEYS.length];
  }
  const modelListOf = (models) => (Array.isArray(models) ? models : N.state?.models);
  function resolveModelInput(modelDisplay, models) {
    const modelList = modelListOf(models);
    if (modelDisplay && typeof modelDisplay === 'object') {
      const enumHint = String(modelDisplay.model_enum || '').trim();
      const meta = resolveModelMeta(modelList, enumHint, modelDisplay.model_label || modelDisplay.label, modelDisplay.bucket_id);
      const candidates = [modelDisplay.model_label, modelDisplay.label, meta?.label,
        modelDisplay.model_requested, modelDisplay.model, modelDisplay.resolved_model];
      const hit = candidates.map((c) => String(c || '').trim())
        .find((s) => !isDefaultModelText(s) && !/^model_/i.test(s));
      const rawEnum = enumHint || candidates.map((c) => String(c || '').trim()).find((s) => /^model_/i.test(s)) || '';
      const fullLabel = hit || (rawEnum ? (humanizeModelEnum(rawEnum) || rawEnum) : '');
      const iconHint = String(meta?.icon || modelDisplay.icon || '').trim();
      return { fullLabel, enumHint, iconHint };
    }
    const raw = String(modelDisplay || '').trim();
    if (isDefaultModelText(raw)) return { fullLabel: '', enumHint: '', iconHint: '' };
    const isEnum = /^model_/i.test(raw);
    const meta = resolveModelMeta(modelList, isEnum ? raw : '', isEnum ? '' : raw);
    const enumHint = isEnum ? raw : String(meta?.model_enum || '').trim();
    const fallback = isEnum ? (humanizeModelEnum(raw) || raw) : raw;
    return {
      fullLabel: (meta?.label && !isDefaultModelText(meta.label)) ? meta.label : fallback,
      enumHint,
      iconHint: String(meta?.icon || '').trim(),
    };
  }
  function compactModelTag(model, models) {
    const modelList = modelListOf(models);
    const raw = (model && typeof model === 'object') || /^model_/i.test(String(model || '').trim())
      ? resolveModelInput(model, modelList).fullLabel : String(model || '').trim();
    if (isDefaultModelText(raw)) return '';
    const norm = normTokens(raw);
    for (const [re, tag] of COMPACT_TAG_RULES) if (re.test(norm)) return tag;
    const short = shortModelLabel(raw).replace(/\s*\([^)]*\)\s*/g, ' ').replace(/\s+/g, ' ').trim();
    return (!short || short.toLowerCase() === 'default') ? '' : (short.length > 7 ? trim(short, 7) : short);
  }
  function matchElementModelEntry(fullLabel, enumHint, iconHint) {
    const explicit = canonicalIconKey(iconHint);
    if (explicit) return ELEMENT_MODEL_MAP[explicit];
    const norm = normTokens(fullLabel);
    const hay = `${norm} ${normTokens(enumHint)}`.trim();
    if (!hay) return null;
    const words = hay.split(/[^a-z0-9]+/).filter(Boolean);
    for (let i = 0; i < words.length; i += 1) {
      const mapped = modelIconAliases[words[i]];
      if (mapped && ELEMENT_MODEL_MAP[mapped]) return ELEMENT_MODEL_MAP[mapped];
    }
    for (const [re, id] of CELESTIAL_MATCH_RULES) if (re.test(hay)) return ELEMENT_MODEL_MAP[id];
    for (const [re, id] of CATHEDRAL_MATCH_RULES) if (re.test(hay)) return ELEMENT_MODEL_MAP[id];
    if (/\b(?:claude|anthropic|openai|gpt|codex|llama|mistral|qwen|deepseek|grok|3p)\b|\b(?:o1|o3|o4)(?:-|\b)/.test(hay)) {
      return threePill(hay);
    }
    for (const [re, id] of TIER_MATCH_RULES) if (re.test(hay)) return ELEMENT_MODEL_MAP[id];
    const stem = stemOfLabel(norm);
    if (!stem) return ELEMENT_MODEL_MAP['pro-next'];
    if (ELEMENT_MODEL_MAP[stem]?.atomicNum) return ELEMENT_MODEL_MAP[stem];
    const pKey = hashPaletteKey(stem);
    return { key: pKey, tone: pKey, symbol: deriveModelSymbol(stem), atomicNum: '' };
  }
  function resolveModelBadge(modelDisplay, models, pack) {
    const rawPack = String(pack || N.ui?.getModelIconPack?.() || 'elements').trim().toLowerCase();
    const resolvedPack = (rawPack === 'elements' || rawPack === 'physics' || rawPack === 'text') ? rawPack : 'elements';
    const modelList = modelListOf(models);
    const { fullLabel, enumHint, iconHint } = resolveModelInput(modelDisplay, modelList);
    const spec = fullLabel
      ? (matchElementModelEntry(fullLabel, enumHint, iconHint) || threePill(fullLabel))
      : { key: '', tone: '', symbol: '', atomicNum: '' };
    const key = spec.key ?? (fullLabel ? '3p' : '');
    const tone = spec.tone ?? (fullLabel ? '3p' : '');
    const hay = `${normTokens(fullLabel)} ${normTokens(enumHint)}`.trim();
    const isNext = Boolean(key && resolvedPack !== 'text' && /\bnext\b/.test(hay));
    const text = fullLabel ? (compactModelTag(fullLabel, modelList) || trim(shortModelLabel(fullLabel), 7)) : '';
    const kind = (resolvedPack === 'text' || !key) ? 'pill'
      : ELEMENT_PLASMA[key]?.celestial ? 'celestial'
      : ELEMENT_PLASMA[key]?.cathedral ? 'cathedral'
      : (key === 'pro-next' || key === 'flash-next' || key === '3p') ? key : 'element';
    return { sig: `${resolvedPack}:${key}:${tone}:${text}${isNext ? ':next' : ''}`, pack: resolvedPack, kind, key, tone,
      isNext, symbol: spec.symbol || '', atomicNum: spec.atomicNum ?? '', text, fullLabel };
  }

  function shortBucketLabel(bucketId) {
    const raw = String(bucketId || '').trim();
    if (!raw) return '';
    const lower = raw.toLowerCase();
    if (lower.startsWith('unmapped:')) {
      const segs = raw.split(':').filter(Boolean);
      return segs.length > 1 ? segs[segs.length - 1] : 'unmapped';
    }
    if (lower.startsWith('cluster:')) return 'cluster';
    const cleaned = lower
      .replace(/^(?:google|gemini|anthropic|openai)-/, '')
      .replace(/-(?:daily|dropdown|dynamic|v\d+)$/g, '');
    return cleaned || lower;
  }
  function hasKnownQuota(m) {
    if (!m || typeof m !== 'object' || m.quota_known === false) return false;
    if (m.quota_known === true) return m.quota_pct === undefined || m.quota_pct === null || Number.isFinite(Number(m.quota_pct));
    return typeof m.quota_pct === 'number' && Number.isFinite(m.quota_pct);
  }
  const clampPct = (v) => Math.max(0, Math.min(100, Math.round(Number(v || 0))));
  function formatModelMetaCompact(m) {
    if (!m || typeof m !== 'object') return '';
    const parts = [];
    if (hasKnownQuota(m)) parts.push(`${clampPct(m.quota_pct)}%`);
    const bLabel = shortBucketLabel(m.bucket_id);
    const unitUpper = String(m.unit || '').trim().toUpperCase();
    if (bLabel) parts.push(unitUpper === 'WTU' ? `${bLabel} WTU` : bLabel);
    else if (unitUpper === 'WTU') parts.push('WTU');
    const st = m.disabled ? 'DISABLED' : m.frozen ? 'FROZEN' : m.verifier_reserve_active ? '40% RES' : '';
    if (st) parts.push(st);
    const cong = String(m.congestion_bucket || '').trim().toLowerCase();
    if (!m.congestion_stale && (cong === 'degraded' || cong === 'slow')) parts.push(cong);
    return parts.join(' · ');
  }
  function formatModelOptionLabel(m) {
    const base = m && typeof m === 'object' ? String(m.label || m.model_enum || '').trim() : '';
    const meta = base ? formatModelMetaCompact(m) : '';
    return !base ? '' : (meta ? `${base} [${meta}]` : base);
  }
  function formatModelTooltip(m) {
    if (!m || typeof m !== 'object') return '';
    const parts = [];
    const add = (k, v) => { if (v) parts.push(`${k}: ${v}`); };
    add('bucket', String(m.bucket_id || '').trim());
    const unitStr = String(m.unit || '').trim();
    if (hasKnownQuota(m)) add('quota', `${clampPct(m.quota_pct)}%${unitStr ? ` ${unitStr}` : ''}`);
    else add('unit', unitStr);
    const resetRaw = String(m.reset_at || m.reset_time || '').trim();
    if (resetRaw && !resetRaw.startsWith('0001-01-01')) add('reset', formatDateTime(resetRaw));
    const pool = String(m.serving_pool || '').trim();
    const cong = String(m.congestion_bucket || '').trim().toLowerCase();
    if (pool) {
      const notes = [cong, m.congestion_stale ? 'stale' : ''].filter(Boolean);
      add('pool', notes.length ? `${pool} (${notes.join(', ')})` : pool);
    } else if (cong) add('congestion', `${cong}${m.congestion_stale ? ' (stale)' : ''}`);
    add('role', String(m.role_tag || '').trim());
    if (m.verifier_reserve_active) parts.push('verifier reserve active (40% floor)');
    if (m.frozen) parts.push('frozen');
    if (m.disabled) parts.push('disabled');
    return parts.join(' · ');
  }

  function findModelInfo(models, modelEnum, modelLabel) {
    if (!Array.isArray(models) || !models.length) return null;
    const enumKey = String(modelEnum || '').trim();
    const labelKey = String(modelLabel || '').trim();
    const lower = labelKey.toLowerCase();
    return (enumKey && models.find((m) => m?.model_enum === enumKey)) || (labelKey && (
      models.find((m) => m?.label === labelKey) || models.find((m) => m && (
        String(m.label || '').toLowerCase() === lower || String(m.model_enum || '').toLowerCase() === lower ||
        (Array.isArray(m.alias_hints) && m.alias_hints.some((a) => String(a || '').toLowerCase() === lower))
      ))
    )) || null;
  }
  function resolveModelMeta(models, modelEnum, modelLabel, bucketId) {
    const matched = findModelInfo(models, modelEnum, modelLabel);
    const cleanBucket = String(bucketId || '').trim();
    if (matched) return cleanBucket && !matched.bucket_id ? { ...matched, bucket_id: cleanBucket } : matched;
    if (!cleanBucket) return null;
    return { label: String(modelLabel || '').trim(), model_enum: String(modelEnum || '').trim(), bucket_id: cleanBucket };
  }
  function shortWorkspaceName(uri) {
    const clean = String(uri || '').replace(/^file:\/\//, '').replace(/\/+$/, '');
    return clean ? (clean.split('/').filter(Boolean).slice(-2).join('/') || clean) : 'Inherited';
  }
  const tailRedact = (m) => {
    const segs = m.split('/').filter(Boolean);
    return segs.length > 2 ? `…/${segs.slice(-2).join('/')}` : '…';
  };
  // Strip local filesystem prefixes and stack frames before rendering errors in UI chrome.
  const redactPaths = (text, maxLen) => {
    let raw = String(text || '');
    if (typeof maxLen === 'number' && maxLen > 0 && raw.length > maxLen) raw = raw.slice(0, maxLen);
    return raw.split('\n').filter((l) => !/^\s+(at\s+|\S+\.go:\d+)/.test(l)).join('\n')
      .replace(/file:\/\/\/[^\s'",)]+/g, shortWorkspaceName)
      .replace(/(?:(?:\/[a-zA-Z0-9._-]+)*\/home|\/Users)\/[^/\s'",)]+(?:\/[^\s'",):]+)*/g, tailRedact)
      .replace(/\/[a-zA-Z0-9._-]+\/src\/cloud\/[^\s'",):]+/g, tailRedact).trim();
  };
  const highlightMentions = (t) => t.replace(/(^|\s)(@[a-zA-Z0-9_-]+)/g, '$1<span class="mention">$2</span>');
  const hasBlockingDissent = (task) => (task?.reviews || []).some((r) => (
    typeof r.dissent === 'boolean' ? r.dissent : String(r.verdict || '').toLowerCase() === 'dissent'
  ));

  function taskBucket(task, hasPendingAttn) {
    if (!task) return 'pending';
    const st = String(task.status || '').trim().toLowerCase();
    if (st === 'rejected' || st === 'breached' || ((st === 'reported' || st === 'reviewed') && hasBlockingDissent(task))) return 'failed';
    if (hasPendingAttn) return 'blocked';
    if (st === 'skipped') return 'skipped';
    if (st === 'cancelled' || st === 'pruned') return 'cancelled';
    if (st === 'superseded') return 'superseded';
    if (st === 'bypassed') return 'bypassed';
    if (st === 'blocked' || st === 'incomplete') return 'blocked';
    if (st === 'active') return 'running';
    if (st === 'waiting_hold') return 'waiting_hold';
    if (st === 'reported' || st === 'reviewed' || st === 'waiting_gate') return 'waiting';
    return st === 'accepted' ? 'ok' : 'pending';
  }
  function accordBucket(accord) {
    const ph = String(accord?.phase || 'open').toLowerCase();
    if (ph === 'decided' || ph === 'resolved') return 'ok';
    return (ph === 'deadlocked' || ph === 'expired' || ph === 'failed') ? 'failed' : 'waiting';
  }
  function bucketPick(b, idx, opts) {
    if (idx === 0 && opts?.cluster) return 'g-cluster';
    if (opts?.sealed && b === 'waiting') return ['g-lock', 'tone-sealed', 'pill-sealed'][idx];
    if (idx > 0 && opts?.accord && b === 'waiting') return idx === 1 ? 'tone-warn' : 'pill-warn';
    return (BUCKET_STYLES[b] || BUCKET_STYLES.pending)[idx];
  }
  const glyphIdForBucket = (b, opts) => bucketPick(b, 0, opts);
  const toneForBucket = (b, opts) => bucketPick(b, 1, opts);
  const pillClassForBucket = (b, opts) => bucketPick(b, 2, opts);
  // Inline SVG for running/superseded/hold glyphs so animations & bespoke DAG surgery icons bypass <use> limits.
  function glyphHtml(glyphId, toneClass = 'tone-muted', size = 12) {
    const inner = glyphId === 'g-running'
      ? '<circle cx="6" cy="6" r="4.1" fill="none" stroke="currentColor" stroke-width="1.35" opacity="0.24"/>' +
        '<path class="glyph-spinner-arc" d="M6 1.9A4.1 4.1 0 1 1 2.2 7.5" fill="none" stroke="currentColor" ' +
        'stroke-width="1.6" stroke-linecap="round"/>' +
        '<circle class="glyph-spinner-static" cx="6" cy="6" r="1.8" fill="currentColor"/>'
      : glyphId === 'g-superseded'
      ? '<path d="M2.5 3.2V6.6C2.5 7.4 3.1 8 3.9 8H9.2" fill="none" stroke="currentColor" stroke-width="1.45" stroke-linecap="round" stroke-linejoin="round"/>' +
        '<path d="M7.1 5.8L9.5 8L7.1 10.2" fill="none" stroke="currentColor" stroke-width="1.45" stroke-linecap="round" stroke-linejoin="round"/>'
      : (glyphId === 'g-hold' || glyphId === 'g-pause')
      ? '<circle cx="6" cy="6" r="4.3" fill="none" stroke="currentColor" stroke-width="1.25" opacity="0.55"/>' +
        '<line x1="4.6" y1="4.1" x2="4.6" y2="7.9" stroke="currentColor" stroke-width="1.45" stroke-linecap="round"/>' +
        '<line x1="7.4" y1="4.1" x2="7.4" y2="7.9" stroke="currentColor" stroke-width="1.45" stroke-linecap="round"/>'
      : `<use href="#${esc(glyphId)}"/>`;
    const spinCls = glyphId === 'g-running' ? ' is-spinning' : '';
    return `<svg class="glyph ${toneClass}${spinCls}" width="${size}" height="${size}" ` +
      `viewBox="0 0 12 12" aria-hidden="true">${inner}</svg>`;
  }
  const TOKEN_POPOVER_CAP = 40;
  const tokenPopoverState = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const boundTokenPops = typeof WeakSet !== 'undefined' ? new WeakSet() : null;
  const boundTokenBtns = typeof WeakSet !== 'undefined' ? new WeakSet() : null;

  function paintTokenPopoverBody(popEl) {
    if (!popEl || !tokenPopoverState) return;
    if (popEl.classList?.contains?.('hidden')) {
      if (popEl.innerHTML) popEl.innerHTML = '';
      return;
    }
    const st = tokenPopoverState.get(popEl);
    if (!st || !st.usage?.total) {
      if (popEl.innerHTML) popEl.innerHTML = '';
      return;
    }
    const { usage, rowHeading, limit } = st;
    const t = usage.total;
    const stat = (v, lbl, cls = '') =>
      `<span><strong${cls ? ` class="${cls}"` : ''}>${esc(formatTokens(v))}</strong> ${lbl}</span>`;
    const parts = [stat(t.input_tokens, 'in'), stat(t.cache_read_tokens, 'cache', 'tone-ok'), stat(t.output_tokens, 'out')];
    if (t.thinking_tokens) parts.push(stat(t.thinking_tokens, 'think'));
    const rows = usage.breakdown || [];
    const cap = Math.max(TOKEN_POPOVER_CAP, Number(limit || TOKEN_POPOVER_CAP));
    const shown = rows.length > cap ? rows.slice(0, cap) : rows;
    const remaining = Math.max(0, rows.length - shown.length);
    const cell = (v, cls = 'token-td-num') => `<div class="${cls}">${esc(formatTokens(v))}</div>`;
    const bodyRows = shown.map((r) => (
      `<div class="token-td-name" title="${esc(r.label)}">${esc(r.label)}</div>` +
      `${cell(r.input_tokens)}${cell(r.cache_read_tokens, 'token-td-num cache')}${cell(r.output_tokens)}`
    )).join('');
    const th = [rowHeading, 'In', 'Cache', 'Out'].map((h) => `<div class="token-th">${esc(h)}</div>`).join('');
    const moreHtml = remaining > 0
      ? `<div class="list-window-foot"><span class="muted-text tnum">Showing ${shown.length} of ${rows.length}</span>`
        + `<button type="button" class="btn-link list-more-inline" data-token-more="1">+${remaining} more</button></div>`
      : '';
    const tableHtml = rows.length ? `<div class="token-table tnum">${th}${bodyRows}</div>${moreHtml}` : '';
    const count = (n, w) => `${esc(String(n || 0))} ${w}${n === 1 ? '' : 's'}`;
    const meta = `${count(t.model_calls, 'call')} · ${count(usage.conversations, 'chat')}${usage.partial ? ' · partial' : ''}`;
    popEl.innerHTML = `<div class="token-totals tnum">${parts.join('')}</div>` +
      `<div class="muted-text tnum" style="margin-bottom:${rows.length ? 8 : 0}px;">${meta}</div>${tableHtml}`;
  }

  function bindTokenPopoverLifecycle(btnEl, popEl) {
    if (popEl && boundTokenPops && !boundTokenPops.has(popEl)) {
      boundTokenPops.add(popEl);
      popEl.addEventListener?.('click', (e) => {
        const moreBtn = e.target?.closest?.('[data-token-more]');
        if (!moreBtn) return;
        e.stopPropagation?.();
        const st = tokenPopoverState?.get(popEl);
        if (!st) return;
        st.limit = (st.limit || TOKEN_POPOVER_CAP) + TOKEN_POPOVER_CAP;
        paintTokenPopoverBody(popEl);
      });
      if (typeof MutationObserver !== 'undefined') {
        let wasHidden = Boolean(popEl.classList?.contains?.('hidden'));
        new MutationObserver(() => {
          const isHidden = Boolean(popEl.classList?.contains?.('hidden'));
          if (isHidden === wasHidden) return;
          wasHidden = isHidden;
          if (isHidden) {
            const st = tokenPopoverState?.get(popEl);
            if (st) st.limit = TOKEN_POPOVER_CAP;
            if (popEl.innerHTML) popEl.innerHTML = '';
          } else {
            paintTokenPopoverBody(popEl);
          }
        }).observe(popEl, { attributes: true, attributeFilter: ['class'] });
      }
    }
    if (btnEl && boundTokenBtns && !boundTokenBtns.has(btnEl)) {
      boundTokenBtns.add(btnEl);
      btnEl.addEventListener?.('click', () => {
        if (!popEl) return;
        if (popEl.classList?.contains?.('hidden')) {
          if (popEl.innerHTML) popEl.innerHTML = '';
        } else {
          paintTokenPopoverBody(popEl);
        }
      });
    }
  }

  function renderTokenPopover(btnEl, popEl, usage, rowHeading) {
    if (!btnEl || !popEl) return;
    const t = usage?.total;
    const sum = (t?.input_tokens || 0) + (t?.output_tokens || 0);
    if (!t || (!sum && !t.cache_read_tokens && !t.model_calls)) {
      [btnEl, popEl].forEach((e) => e.classList.add('hidden'));
      tokenPopoverState?.delete(popEl);
      if (popEl.innerHTML) popEl.innerHTML = '';
      return;
    }
    btnEl.textContent = `${formatTokens(sum + (t.cache_read_tokens || 0))} tok${usage.partial ? '…' : ''}`;
    btnEl.title = 'Inspect token breakdown';
    btnEl.classList.remove('hidden');
    bindTokenPopoverLifecycle(btnEl, popEl);
    const prev = tokenPopoverState?.get(popEl);
    tokenPopoverState?.set(popEl, {
      usage,
      rowHeading,
      limit: (prev && !popEl.classList?.contains?.('hidden')) ? (prev.limit || TOKEN_POPOVER_CAP) : TOKEN_POPOVER_CAP,
    });
    if (popEl.classList?.contains?.('hidden')) {
      if (popEl.innerHTML) popEl.innerHTML = '';
      return;
    }
    paintTokenPopoverBody(popEl);
  }

  // Only permission requests and questions need a person. Autonomous notices
  // (deadlocked accords, exhausted rework, escalations) stay with the coordinator.
  const isActionableAttentionKind = (kind) => {
    const k = String(kind || '').trim().toLowerCase();
    return k !== 'question_answered' && (k === 'pending_permission' || k.includes('question'));
  };
  const isActionableAttention = (ev) => Boolean(ev && ev.pending && isActionableAttentionKind(ev.kind));

  N.fmt = { qs, trim, esc, sentenceCase, isActionableAttentionKind, isActionableAttention, formatStatusLabel, formatActionLabel, isGhostTaskStatus, formatShortTime, formatDateTime,
    formatDurationMs, elapsedBetween, formatRelativeAge, formatTokens, shortModelLabel, ELEMENT_MODEL_MAP,
    ELEMENT_PLASMA, compactModelTag, resolveModelBadge, resolveGyroKey, setModelIconAliases, getModelIconAliases, shortBucketLabel, formatModelMetaCompact, formatModelOptionLabel,
    formatModelTooltip, findModelInfo, resolveModelMeta, shortWorkspaceName, redactPaths, highlightMentions,
    hasBlockingDissent, taskBucket, accordBucket, glyphIdForBucket, toneForBucket,
    pillClassForBucket, glyphHtml, renderTokenPopover };
})(window);
