// Read-only Turn Loop Decision Cards & AuxPane Capacity Projection (Revision 5 §8.2).
// Strictly presentation-only: zero agent wakes, zero LLM calls, zero capacity grants.
// Mounts onto window.__nectere.decisionCards for standalone or AuxPane hosting.
(function (root) {
  'use strict';

  const N = (root.__nectere = root.__nectere || {});

  const SCHEMA_VERSION = 'nectere/turnloop-decision-cards/v1';
  const MAX_RETAINED_CARDS = 64;
  const MAX_TIMELINE_POINTS = 64;
  const MAX_DETAIL_CACHE = 24;
  const DEFAULT_PAGE_SIZE = 20;
  const PAGE_STEP = 20;
  const MAX_RENDERED_TEXT_CHARS = 2400;

  const EIGHT_DIMENSIONS = [
    'workforce', 'graph', 'progress', 'resources',
    'models', 'verification', 'cooperation', 'completion',
  ];

  const DIMENSION_LABELS = {
    workforce: 'Workforce',
    graph: 'Graph',
    progress: 'Progress',
    resources: 'Resources',
    models: 'Models',
    verification: 'Verification',
    cooperation: 'Cooperation',
    completion: 'Completion',
  };

  const DISPOSITION_PILLS = {
    act: 'pill-active',
    keep: 'pill-ok',
    blocked: 'pill-warn',
    unknown: 'pill-err',
  };

  const CARD_STRIPE_BY_STATUS = {
    act: 'stripe-active',
    keep: 'stripe-ok',
    blocked: 'stripe-warn',
    unknown: 'stripe-err',
  };

  // Defense-in-depth patterns for operator-safe projection. The Go server enforces
  // contract.ValidatePublicText and evidence.AuditPublicPayload first; the widget
  // still strips or refuses any leaked sensitive patterns client-side.
  const RE_CONTROL = /[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]/g;
  const RE_EMAIL = /\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b/g;
  const RE_UUID = /\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/gi;
  const RE_SWM = /\bswm-[A-Za-z0-9_-]{4,}\b/gi;
  const RE_CONV = /\bconv:[A-Za-z0-9._:-]+\b/gi;
  const RE_KEY_PREFIX = /\b(?:prompt|transcript|private_deliberation|deliberation|system_prompt|authorization|cookie)\s*:\s*[^\n]*/gi;
  const RE_SECRET_TOKEN = /\b(?:sk-[A-Za-z0-9_-]{12,}|gh[pousr]_[A-Za-z0-9_]{12,}|AIza[A-Za-z0-9_-]{16,}|Bearer\s+[A-Za-z0-9._-]{8,})\b/g;
  const RE_UNIX_PATH = /(^|[\s"'=(])\/(?:usr|home|Users|var|tmp|etc|opt|google|mnt|srv|root)\/[^\s"')]+/g;
  const RE_WIN_PATH = /\b[A-Za-z]:\\[^\s"']+/g;

  const FORBIDDEN_RAW_KEYS = {
    prompt: true, prompts: true, transcript: true, transcripts: true,
    private_deliberation: true, deliberation: true, raw_args: true,
    raw_cwd: true, host_path: true, user_email: true,
  };

  function redactPublicText(raw, fallback) {
    const fb = typeof fallback === 'string' ? fallback : '';
    if (raw === null || raw === undefined) return { text: fb, redacted: false };
    let text = String(raw).replace(RE_CONTROL, ' ').replace(/\s+/g, ' ').trim();
    if (!text) return { text: fb, redacted: false };

    let redacted = false;
    const apply = (re, repl) => {
      text = text.replace(re, (...args) => {
        redacted = true;
        return typeof repl === 'function' ? repl(...args) : repl;
      });
    };
    apply(RE_KEY_PREFIX, '[redacted]');
    apply(RE_SECRET_TOKEN, '[redacted-token]');
    apply(RE_EMAIL, '[redacted-email]');
    apply(RE_SWM, '[redacted-swarm]');
    apply(RE_CONV, '[redacted-conv]');
    apply(RE_UUID, '[redacted-id]');
    apply(RE_WIN_PATH, '[redacted-path]');
    apply(RE_UNIX_PATH, (_, pfx) => pfx + '[redacted-path]');

    text = text.trim();
    return text ? { text: text, redacted: redacted } : { text: fb, redacted: redacted };
  }

  function redactCardText(raw) {
    if (raw === null || raw === undefined) return { text: '', redacted: false };
    const lines = String(raw).replace(/\r\n/g, '\n').split('\n').slice(0, 24);
    let anyRedacted = false;
    const cleanLines = lines.map((line) => {
      if (!line.trim()) return '';
      const r = redactPublicText(line, '[redacted]');
      if (r.redacted) anyRedacted = true;
      return r.text;
    });
    let joined = cleanLines.join('\n').trim();
    if (joined.length > MAX_RENDERED_TEXT_CHARS) {
      joined = joined.slice(0, MAX_RENDERED_TEXT_CHARS) + '...';
    }
    return { text: joined, redacted: anyRedacted };
  }

  function asInt(v, defVal) {
    const n = Number(v);
    return Number.isFinite(n) ? Math.trunc(n) : (defVal === undefined ? 0 : defVal);
  }

  function asNonNegInt(v, defVal) {
    const n = asInt(v, defVal);
    return n < 0 ? 0 : n;
  }

  function asNumOrNull(v) {
    if (v === null || v === undefined || v === '') return null;
    const n = Number(v);
    return Number.isFinite(n) ? n : null;
  }

  function cleanLabel(raw, defLabel) {
    return redactPublicText(raw, defLabel || '').text;
  }

  function hasForbiddenPayloadFields(obj, depth) {
    if (!obj || typeof obj !== 'object' || depth > 5) return false;
    if (Array.isArray(obj)) {
      return obj.some((item) => hasForbiddenPayloadFields(item, depth + 1));
    }
    const keys = Object.keys(obj);
    for (let i = 0; i < keys.length; i++) {
      if (FORBIDDEN_RAW_KEYS[keys[i]]) return true;
      if (hasForbiddenPayloadFields(obj[keys[i]], depth + 1)) return true;
    }
    return false;
  }

  function normalizeEvidenceRefs(refs) {
    if (!Array.isArray(refs)) return [];
    const out = [];
    for (let i = 0; i < refs.length && out.length < 16; i++) {
      const ref = refs[i];
      if (!ref || typeof ref !== 'object') continue;
      const kind = cleanLabel(ref.kind, '');
      const refId = cleanLabel(ref.ref_id, '');
      if (!kind || !refId) continue;
      const item = { kind: kind, ref_id: refId };
      if (typeof ref.digest === 'string' && /^[0-9a-f]{64}$/.test(ref.digest)) item.digest = ref.digest;
      out.push(item);
    }
    return out;
  }

  function normalizeDisposition(dimKey, raw) {
    const src = raw && typeof raw === 'object' ? raw : {};
    const status = DISPOSITION_PILLS[src.status] ? src.status : 'unknown';
    const reason = cleanLabel(src.reason, status === 'unknown' ? 'missing_evidence' : 'no_change');
    const summaryRes = redactPublicText(src.summary, status === 'unknown' ? 'evidence missing' : reason);
    return {
      dimension: dimKey,
      label: DIMENSION_LABELS[dimKey] || dimKey,
      status: status,
      reason: reason,
      limiting_dimension: cleanLabel(src.limiting_dimension, ''),
      reused_from_snapshot_id: cleanLabel(src.reused_from_snapshot_id, ''),
      summary: summaryRes.text,
      evidence_refs: normalizeEvidenceRefs(src.evidence_refs),
      client_redacted: summaryRes.redacted,
    };
  }

  function normalizeDispositions(rawDisps) {
    if (Array.isArray(rawDisps)) {
      const byDim = {};
      for (let i = 0; i < rawDisps.length; i++) {
        const d = rawDisps[i];
        if (d && typeof d.dimension === 'string') byDim[d.dimension] = d;
      }
      return EIGHT_DIMENSIONS.map((dim) => normalizeDisposition(dim, byDim[dim]));
    }
    const obj = rawDisps && typeof rawDisps === 'object' ? rawDisps : {};
    return EIGHT_DIMENSIONS.map((dim) => normalizeDisposition(dim, obj[dim]));
  }

  function normalizeBlockerCounts(raw) {
    const out = {};
    if (!raw || typeof raw !== 'object') return out;
    const keys = Object.keys(raw).sort();
    for (let i = 0; i < keys.length; i++) {
      const k = cleanLabel(keys[i], '');
      const cnt = asNonNegInt(raw[keys[i]], 0);
      if (k && cnt > 0) out[k] = cnt;
    }
    return out;
  }

  function normalizeCardItem(raw) {
    if (!raw || typeof raw !== 'object') return null;
    const cardRaw = raw.card && typeof raw.card === 'object' ? raw.card : raw;
    const wfRaw = cardRaw.workforce && typeof cardRaw.workforce === 'object' ? cardRaw.workforce : {};
    const decisionId = cleanLabel(raw.decision_id || cardRaw.decision_id, '');
    if (!decisionId) return null;

    const dispositions = normalizeDispositions(cardRaw.dispositions);
    const unknownDims = dispositions.filter((d) => d.status === 'unknown').map((d) => d.dimension);
    const blockedDims = dispositions.filter((d) => d.status === 'blocked').map((d) => d.dimension);
    const blockers = normalizeBlockerCounts(cardRaw.blocker_counts);
    const totalBlockers = Object.keys(blockers).reduce((acc, k) => acc + blockers[k], 0);
    const actionSummary = Array.isArray(cardRaw.action_summary)
      ? cardRaw.action_summary.slice(0, 16).map((s) => redactPublicText(s, '').text).filter(Boolean)
      : [];

    const pickInt = (a, b) => asNonNegInt(a !== undefined ? a : b, 0);
    const turnSequence = pickInt(raw.turn_sequence, cardRaw.turn_sequence);
    const active = pickInt(raw.active, wfRaw.active);
    const pendingLaunches = pickInt(raw.pending_launches, wfRaw.starting);
    const draining = pickInt(raw.draining, wfRaw.draining);
    const additionalOpenings = pickInt(raw.additional_openings, wfRaw.additional_openings);
    const targetActive = pickInt(raw.target_active, cardRaw.target_active);

    const unusedExpl = redactPublicText(cardRaw.unused_slots_explanation, '').text;
    const outcomeSummary = redactPublicText(
      raw.outcome_summary !== undefined ? raw.outcome_summary : cardRaw.outcome_summary,
      'pending observed outcomes'
    ).text;

    let overallStatus = 'keep';
    if (unknownDims.length > 0) overallStatus = 'unknown';
    else if (dispositions.some((d) => d.status === 'act')) overallStatus = 'act';
    else if (blockedDims.length > 0 || totalBlockers > 0) overallStatus = 'blocked';

    return {
      seq: pickInt(raw.seq, turnSequence),
      decision_id: decisionId,
      turn_sequence: turnSequence,
      phase: cleanLabel(raw.phase || cardRaw.phase, 'unknown'),
      policy_version: cleanLabel(raw.policy_version || cardRaw.policy_version, 'unknown'),
      fallback: Boolean(raw.fallback || cardRaw.fallback),
      active: active,
      pending_launches: pendingLaunches,
      draining: draining,
      additional_openings: additionalOpenings,
      ready_work_count: pickInt(raw.ready_work_count, cardRaw.ready_work_count),
      eligible_review_count: pickInt(raw.eligible_review_count, cardRaw.eligible_review_count),
      split_candidate_count: asNonNegInt(cardRaw.split_candidate_count, 0),
      target_active: targetActive,
      action_count: asNonNegInt(raw.action_count, actionSummary.length),
      no_change_reason: cleanLabel(raw.no_change_reason, ''),
      outcome_summary: outcomeSummary,
      unused_slots_explanation: unusedExpl,
      why_not_expanded: redactPublicText(raw.why_not_expanded, unusedExpl).text,
      rendered_text: redactCardText(raw.rendered_text).text,
      evaluated_at: cleanLabel(raw.evaluated_at, ''),
      has_unknown_checks: unknownDims.length > 0 || Boolean(raw.has_unknown_checks),
      unknown_dimensions: unknownDims,
      blocked_dimensions: blockedDims,
      blocker_counts: blockers,
      total_blockers: Math.max(asNonNegInt(raw.total_blockers, 0), totalBlockers),
      action_summary: actionSummary,
      dispositions: dispositions,
      overall_status: overallStatus,
      workforce: {
        desired: asNonNegInt(wfRaw.desired, targetActive),
        admitted: asNonNegInt(wfRaw.admitted, active + pendingLaunches),
        starting: pendingLaunches,
        active: active,
        parked: asNonNegInt(wfRaw.parked, 0),
        draining: draining,
        additional_openings: additionalOpenings,
        max_member_slots: asNonNegInt(wfRaw.max_member_slots, active + pendingLaunches + additionalOpenings),
      },
    };
  }

  function normalizeTimelinePoint(raw) {
    if (!raw || typeof raw !== 'object') return null;
    return {
      seq: asNonNegInt(raw.seq, 0),
      observed_at: cleanLabel(raw.observed_at, ''),
      phase: cleanLabel(raw.phase, ''),
      active: asNonNegInt(raw.active, 0),
      starting: asNonNegInt(raw.starting, 0),
      draining: asNonNegInt(raw.draining, 0),
      additional_openings: asNonNegInt(raw.additional_openings, 0),
      target_active: asNonNegInt(raw.target_active, 0),
      ready_work_count: asNonNegInt(raw.ready_work_count, 0),
      eligible_review_count: asNonNegInt(raw.eligible_review_count, 0),
      evaluation_latency_ms: Math.max(0, Number(raw.evaluation_latency_ms) || 0),
      fallback: Boolean(raw.fallback),
    };
  }

  function normalizeMissedParallelism(raw) {
    if (!raw || typeof raw !== 'object') {
      return {
        known: false, total_missed_task_seconds: null, exact_missed_task_seconds: 0,
        lower_bound_missed_task_seconds: 0, contains_lower_bound: false,
        known_interval_count: 0, known_interval_seconds: 0,
        unknown_interval_count: 0, unknown_interval_seconds: 0,
        has_unknown_gaps: true, current_latent_split_count: 0,
        max_latent_split_count: 0, blockers_by_reason: {},
      };
    }
    const total = asNumOrNull(raw.total_missed_task_seconds);
    const knownCount = asNonNegInt(raw.known_interval_count, 0);
    const unknownCount = asNonNegInt(raw.unknown_interval_count, 0);
    return {
      known: total !== null && knownCount > 0,
      total_missed_task_seconds: total,
      exact_missed_task_seconds: Math.max(0, Number(raw.exact_missed_task_seconds) || 0),
      lower_bound_missed_task_seconds: Math.max(0, Number(raw.lower_bound_missed_task_seconds) || 0),
      contains_lower_bound: Boolean(raw.contains_lower_bound),
      known_interval_count: knownCount,
      known_interval_seconds: Math.max(0, Number(raw.known_interval_seconds) || 0),
      unknown_interval_count: unknownCount,
      unknown_interval_seconds: Math.max(0, Number(raw.unknown_interval_seconds) || 0),
      has_unknown_gaps: Boolean(raw.has_unknown_gaps) || unknownCount > 0 || total === null,
      current_latent_split_count: asNonNegInt(raw.current_latent_split_count, 0),
      max_latent_split_count: asNonNegInt(raw.max_latent_split_count, 0),
      blockers_by_reason: normalizeBlockerCounts(raw.blockers_by_reason),
    };
  }

  function normalizePool(raw) {
    if (!raw || typeof raw !== 'object') return null;
    const p = raw.pressure && typeof raw.pressure === 'object' ? raw.pressure : {};
    return {
      known: Boolean(raw.known),
      pool_label: cleanLabel(raw.pool_label, 'local-pool'),
      owner_epoch: asNonNegInt(raw.owner_epoch, 0),
      pool_rev: asNonNegInt(raw.pool_rev, 0),
      running_count: asNonNegInt(raw.running_count, 0),
      starting_count: asNonNegInt(raw.starting_count, 0),
      draining_count: asNonNegInt(raw.draining_count, 0),
      queued_count: asNonNegInt(raw.queued_count, 0),
      quarantined_count: asNonNegInt(raw.quarantined_count, 0),
      free_cpu_milli: asNonNegInt(raw.free_cpu_milli, 0),
      free_memory_mib: asNonNegInt(raw.free_memory_mib, 0),
      cordoned: Boolean(raw.cordoned),
      cordon_reason: cleanLabel(raw.cordon_reason, ''),
      pressure: {
        cpu_pressure_high: Boolean(p.cpu_pressure_high),
        memory_pressure_high: Boolean(p.memory_pressure_high),
        pause_starts: Boolean(p.pause_starts),
      },
    };
  }

  function normalizeCoverageGaps(rawList) {
    if (!Array.isArray(rawList)) return [];
    const out = [];
    for (let i = 0; i < rawList.length && out.length < 16; i++) {
      const g = rawList[i];
      if (!g || typeof g !== 'object') continue;
      out.push({
        runtime: cleanLabel(g.runtime, 'unknown'),
        role: cleanLabel(g.role, 'unknown'),
        adapter_mode: cleanLabel(g.adapter_mode, ''),
        coverage_gap: Boolean(g.coverage_gap),
        gap_reason: cleanLabel(g.gap_reason, ''),
        missing_boundaries: Array.isArray(g.missing_boundaries)
          ? g.missing_boundaries.slice(0, 8).map((b) => cleanLabel(b, '')).filter(Boolean)
          : [],
        observed_turns: asNonNegInt(g.observed_turns, 0),
        evaluated_all_eight: asNonNegInt(g.evaluated_all_eight, 0),
        missing_hooks: asNonNegInt(g.missing_hooks, 0),
        sequence_gaps: asNonNegInt(g.sequence_gaps, 0),
      });
    }
    return out;
  }

  function mergeBoundedList(existing, incoming, maxItems, keyFn, cmpFn, keepTail) {
    const byKey = {};
    const combined = [];
    const pushItem = (item) => {
      if (!item) return;
      const k = keyFn(item);
      if (!k) return;
      if (Object.prototype.hasOwnProperty.call(byKey, k)) {
        combined[byKey[k]] = item;
        return;
      }
      byKey[k] = combined.length;
      combined.push(item);
    };
    if (Array.isArray(existing)) existing.forEach(pushItem);
    if (Array.isArray(incoming)) incoming.forEach(pushItem);
    combined.sort(cmpFn);
    const evicted = combined.length > maxItems ? combined.length - maxItems : 0;
    const items = evicted === 0
      ? combined
      : (keepTail ? combined.slice(combined.length - maxItems) : combined.slice(0, maxItems));
    return { items: items, evicted: evicted };
  }

  function mergeBoundedCards(existing, incoming, maxCards) {
    const res = mergeBoundedList(
      existing,
      incoming,
      maxCards > 0 ? maxCards : MAX_RETAINED_CARDS,
      (c) => c.decision_id,
      (a, b) => {
        if (a.seq !== b.seq) return b.seq - a.seq;
        if (a.turn_sequence !== b.turn_sequence) return b.turn_sequence - a.turn_sequence;
        return a.decision_id < b.decision_id ? 1 : (a.decision_id > b.decision_id ? -1 : 0);
      },
      false
    );
    return { cards: res.items, evicted: res.evicted };
  }

  function mergeBoundedTimeline(existing, incoming, maxPts) {
    return mergeBoundedList(
      existing,
      incoming,
      maxPts > 0 ? maxPts : MAX_TIMELINE_POINTS,
      (pt) => String(pt.seq) + '|' + pt.observed_at,
      (a, b) => a.seq - b.seq,
      true
    ).items;
  }

  function normalizePayload(raw, prevCommitted) {
    if (!raw || typeof raw !== 'object') throw new Error('decision cards payload must be an object');
    if (raw.read_only === false) throw new Error('refusing non-read-only decision card payload');
    if (raw.schema_version && raw.schema_version !== SCHEMA_VERSION) {
      throw new Error('unsupported decision card schema version: ' + String(raw.schema_version));
    }
    if (hasForbiddenPayloadFields(raw, 0)) throw new Error('rejected payload containing forbidden private field');

    const available = raw.available !== undefined ? Boolean(raw.available) : true;
    const sinceSeq = asNonNegInt(raw.since_seq, 0);
    const deltaTruncated = Boolean(raw.delta_truncated);
    const canAppendDelta = Boolean(
      prevCommitted && prevCommitted.available && available && sinceSeq > 0 && !deltaTruncated &&
      (!prevCommitted.swarm_cohort || !raw.swarm_cohort || prevCommitted.swarm_cohort === raw.swarm_cohort)
    );

    const incomingCards = Array.isArray(raw.cards) ? raw.cards.map(normalizeCardItem).filter(Boolean) : [];
    const latestCard = raw.latest_card ? normalizeCardItem(raw.latest_card) : null;
    if (latestCard && !incomingCards.some((c) => c.decision_id === latestCard.decision_id)) {
      incomingCards.unshift(latestCard);
    }

    const mergedCards = canAppendDelta
      ? mergeBoundedCards(prevCommitted.cards, incomingCards, MAX_RETAINED_CARDS)
      : mergeBoundedCards([], incomingCards, MAX_RETAINED_CARDS);

    const incomingTL = Array.isArray(raw.timeline) ? raw.timeline.map(normalizeTimelinePoint).filter(Boolean) : [];
    const mergedTL = canAppendDelta
      ? mergeBoundedTimeline(prevCommitted.timeline, incomingTL, MAX_TIMELINE_POINTS)
      : mergeBoundedTimeline([], incomingTL, MAX_TIMELINE_POINTS);

    return {
      schema_version: SCHEMA_VERSION,
      available: available,
      unavailable_reason: cleanLabel(raw.unavailable_reason, available ? '' : 'native_turn_loop_disabled'),
      read_only: true,
      swarm_cohort: cleanLabel(raw.swarm_cohort, ''),
      revision: asNonNegInt(raw.revision, mergedCards.cards[0]?.seq || 0),
      since_seq: sinceSeq,
      delta_truncated: deltaTruncated,
      timeline_truncated: Boolean(raw.timeline_truncated),
      history_bounded: true,
      history_limit: asNonNegInt(raw.history_limit, MAX_RETAINED_CARDS),
      retained_turn_count: Math.max(asNonNegInt(raw.retained_turn_count, 0), mergedCards.cards.length),
      retained_turn_cap: Math.max(asNonNegInt(raw.retained_turn_cap, 0), mergedCards.cards.length),
      evicted_turn_count: asNonNegInt(raw.evicted_turn_count, 0),
      client_evicted_count: (canAppendDelta ? asNonNegInt(prevCommitted.client_evicted_count, 0) : 0) + mergedCards.evicted,
      latest_card: latestCard || mergedCards.cards[0] || null,
      cards: mergedCards.cards,
      timeline: mergedTL,
      missed_parallelism: normalizeMissedParallelism(raw.missed_parallelism),
      pool: normalizePool(raw.pool),
      coverage_gaps: normalizeCoverageGaps(raw.coverage_gaps),
      forecasts_excluded: asNonNegInt(raw.forecasts_excluded, 0),
      held_out_excluded: asNonNegInt(raw.held_out_excluded, 0),
    };
  }

  function normalizeDetailPayload(raw) {
    if (!raw || typeof raw !== 'object') throw new Error('decision card detail must be an object');
    if (raw.read_only === false) throw new Error('refusing non-read-only decision card detail');
    if (raw.schema_version && raw.schema_version !== SCHEMA_VERSION) throw new Error('unsupported decision card detail schema');
    if (hasForbiddenPayloadFields(raw, 0)) throw new Error('rejected detail containing forbidden private field');

    const det = raw.detail && typeof raw.detail === 'object' ? raw.detail : raw;
    const baseCard = normalizeCardItem({
      seq: det.seq,
      decision_id: det.card?.decision_id,
      turn_sequence: det.card?.turn_sequence,
      phase: det.card?.phase,
      policy_version: det.card?.policy_version,
      fallback: det.card?.fallback,
      evaluated_at: det.evaluated_at,
      no_change_reason: det.no_change_reason,
      why_not_expanded: det.why_not_expanded,
      rendered_text: det.rendered_text,
      card: det.card || {},
    });
    if (!baseCard) throw new Error('decision card detail missing card identity');

    const actions = (Array.isArray(det.actions) ? det.actions : []).slice(0, 64).map((a, idx) => {
      const obj = a && typeof a === 'object' ? a : {};
      return {
        action_id: cleanLabel(obj.action_id, 'act-' + (idx + 1)),
        kind: cleanLabel(obj.kind, 'unknown'),
        dimension: cleanLabel(obj.dimension, 'workforce'),
        authority_mode: cleanLabel(obj.authority_mode, 'advisory'),
        reason: cleanLabel(obj.reason, 'no_change'),
        summary: redactPublicText(obj.summary, cleanLabel(obj.kind, 'action')).text,
        status: cleanLabel(obj.status, 'unknown'),
        status_reason: cleanLabel(obj.status_reason, ''),
        receipt_ref: cleanLabel(obj.receipt_ref, ''),
        pending_launch_count: asNonNegInt(obj.pending_launch_count, 0),
        evidence_refs: normalizeEvidenceRefs(obj.evidence_refs),
      };
    });

    const outcomesRaw = Array.isArray(det.outcomes) ? det.outcomes : [];
    const outcomes = [];
    let clientFilteredForecasts = 0;
    for (let i = 0; i < outcomesRaw.length && outcomes.length < 32; i++) {
      const o = outcomesRaw[i];
      if (!o || typeof o !== 'object') continue;
      const hasUnchosen = Array.isArray(o.unchosen_alternatives) && o.unchosen_alternatives.length > 0;
      if (o.forecast_separated !== true || o.is_forecast === true || o.kind === 'forecast' || o.forecast_ref || hasUnchosen) {
        clientFilteredForecasts++;
        continue;
      }
      const vp = o.verified_progress && typeof o.verified_progress === 'object' ? o.verified_progress : {};
      const u = o.observed_usage && typeof o.observed_usage === 'object' ? o.observed_usage : null;
      outcomes.push({
        outcome_id: cleanLabel(o.outcome_id, 'out-' + (i + 1)),
        status: cleanLabel(o.status, 'inconclusive'),
        policy_version: cleanLabel(o.policy_version, 'unknown'),
        workload_class: cleanLabel(o.workload_class, ''),
        profile_id: cleanLabel(o.profile_id, ''),
        verified_progress: {
          accepted_outputs: asNonNegInt(vp.accepted_outputs, 0),
          verified_checkpoints: asNonNegInt(vp.verified_checkpoints, 0),
          unlocked_dependencies: asNonNegInt(vp.unlocked_dependencies, 0),
          resolved_uncertainties: asNonNegInt(vp.resolved_uncertainties, 0),
        },
        observed_usage: u
          ? { known: Boolean(u.known), peak_cpu_milli: asNonNegInt(u.peak_cpu_milli, 0), peak_memory_mib: asNonNegInt(u.peak_memory_mib, 0) }
          : { known: false, peak_cpu_milli: 0, peak_memory_mib: 0 },
        evidence_refs: normalizeEvidenceRefs(o.evidence_refs),
        recorded_at: cleanLabel(o.recorded_at, ''),
        forecast_separated: true,
      });
    }

    return {
      decision_id: baseCard.decision_id,
      seq: asNonNegInt(det.seq, baseCard.seq),
      evaluated_at: cleanLabel(det.evaluated_at, baseCard.evaluated_at),
      evaluation_latency_ms: Math.max(0, Number(det.evaluation_latency_ms) || 0),
      card: baseCard,
      dispositions: normalizeDispositions(det.dispositions || det.card?.dispositions),
      actions: actions,
      actions_truncated: Boolean(raw.actions_truncated),
      outcomes: outcomes,
      outcomes_truncated: Boolean(raw.outcomes_truncated),
      no_change_reason: cleanLabel(det.no_change_reason, ''),
      no_change_explanation: redactPublicText(det.no_change_explanation, '').text,
      why_not_expanded: redactPublicText(det.why_not_expanded, baseCard.why_not_expanded).text,
      rendered_text: redactCardText(det.rendered_text || baseCard.rendered_text).text,
      redacted_fields: asNonNegInt(det.redacted_fields, 0),
      snapshot_digest: cleanLabel(det.snapshot_digest, ''),
      pending_receipts: asNonNegInt(det.pending_receipts, 0),
      observed_outcomes: outcomes.length,
      forecasts_excluded: asNonNegInt(det.forecasts_excluded, 0) + clientFilteredForecasts,
      client_filtered_forecasts: clientFilteredForecasts,
    };
  }

  function computeChartSeries(committed) {
    if (!committed) return [];
    let pts = Array.isArray(committed.timeline) && committed.timeline.length > 0 ? committed.timeline : [];
    if (pts.length === 0 && Array.isArray(committed.cards) && committed.cards.length > 0) {
      pts = committed.cards.slice(0, MAX_TIMELINE_POINTS).slice().reverse().map((c) => ({
        seq: c.seq || c.turn_sequence,
        observed_at: c.evaluated_at,
        phase: c.phase,
        active: c.active,
        starting: c.pending_launches,
        draining: c.draining,
        additional_openings: c.additional_openings,
        target_active: c.target_active,
        ready_work_count: c.ready_work_count,
        eligible_review_count: c.eligible_review_count,
      }));
    }
    return pts.slice(-MAX_TIMELINE_POINTS);
  }

  function formatMissedMetric(mp) {
    if (!mp) return { label: 'Unknown', pillClass: 'pill-muted', detail: 'Missed parallelism telemetry unavailable.' };
    if (mp.total_missed_task_seconds === null || mp.total_missed_task_seconds === undefined) {
      const parts = [mp.known_interval_count + ' known intervals', mp.unknown_interval_count + ' unknown gaps'];
      if (mp.unknown_interval_seconds > 0) parts.push(mp.unknown_interval_seconds.toFixed(1) + 's unmeasured');
      if (mp.max_latent_split_count > 0) parts.push(mp.max_latent_split_count + ' latent splits (excluded)');
      return { label: 'Unknown (not zero)', pillClass: 'pill-warn', detail: parts.join(' · ') };
    }
    const val = Number(mp.total_missed_task_seconds);
    const label = (mp.contains_lower_bound ? '>=' : '') + val.toFixed(1) + ' task-s' +
      (val === 0 && !mp.has_unknown_gaps ? ' (exact zero)' : '');
    const parts = [mp.known_interval_count + ' known intervals (' + mp.known_interval_seconds.toFixed(1) + 's)'];
    if (mp.has_unknown_gaps) parts.push(mp.unknown_interval_count + ' unknown gaps (' + mp.unknown_interval_seconds.toFixed(1) + 's unmeasured)');
    if (mp.contains_lower_bound) parts.push('includes lower bound (' + mp.lower_bound_missed_task_seconds.toFixed(1) + ' task-s)');
    if (mp.max_latent_split_count > 0) parts.push(mp.max_latent_split_count + ' latent splits tracked separately');
    return { label: label, pillClass: mp.has_unknown_gaps ? 'pill-warn' : (val > 0 ? 'pill-info' : 'pill-ok'), detail: parts.join(' · ') };
  }

  function safeDomToken(raw) {
    return String(raw || 'item').replace(/[^A-Za-z0-9_-]+/g, '-').slice(0, 64) || 'item';
  }

  function formatBlockersMap(blockers) {
    const keys = blockers ? Object.keys(blockers).sort() : [];
    return keys.length === 0 ? 'none' : keys.map((k) => blockers[k] + ' ' + k).join(' · ');
  }

  function getDoc(container) {
    if (container && container.ownerDocument) return container.ownerDocument;
    if (typeof root.document !== 'undefined' && root.document) return root.document;
    return typeof document !== 'undefined' ? document : null;
  }

  function appendChildCompat(parent, child) {
    if (!parent || child === null || child === undefined) return;
    if (typeof parent.append === 'function') parent.append(child);
    else if (typeof parent.appendChild === 'function') parent.appendChild(child);
    else if (Array.isArray(parent.children)) parent.children.push(child);
  }

  function replaceChildrenCompat(parent, children) {
    if (!parent) return;
    if (typeof parent.replaceChildren === 'function') {
      parent.replaceChildren.apply(parent, children);
      return;
    }
    if (Array.isArray(parent.children)) parent.children.length = 0;
    while (parent.firstChild && typeof parent.removeChild === 'function') parent.removeChild(parent.firstChild);
    children.forEach((c) => appendChildCompat(parent, c));
  }

  function createDomHelper(doc) {
    const setAttrs = (node, attrs) => {
      if (!attrs) return;
      Object.keys(attrs).forEach((k) => {
        if (attrs[k] === undefined || attrs[k] === null) return;
        if (typeof node.setAttribute === 'function') node.setAttribute(k, String(attrs[k]));
        else node[k] = String(attrs[k]);
      });
    };
    const el = (tagName, opts, children) => {
      const node = doc.createElement(tagName);
      const o = opts || {};
      if (o.id) setAttrs(node, { id: o.id });
      if (o.className) {
        if (typeof node.setAttribute === 'function') node.setAttribute('class', o.className);
        node.className = o.className;
      }
      if (tagName === 'button') {
        const btnType = o.type || 'button';
        setAttrs(node, { type: btnType });
        node.type = btnType;
      }
      setAttrs(node, o.attrs);
      if (o.hidden) {
        setAttrs(node, { hidden: 'hidden' });
        node.hidden = true;
      }
      if (o.text !== undefined && o.text !== null) node.textContent = String(o.text);
      if (o.onClick) {
        if (typeof node.addEventListener === 'function') node.addEventListener('click', o.onClick);
        else node.onclick = o.onClick;
      }
      if (Array.isArray(children)) children.forEach((c) => appendChildCompat(node, c));
      return node;
    };
    const svgEl = (tagName, attrs, children) => {
      const node = typeof doc.createElementNS === 'function'
        ? doc.createElementNS('http://www.w3.org/2000/svg', tagName)
        : doc.createElement(tagName);
      setAttrs(node, attrs);
      if (Array.isArray(children)) children.forEach((c) => appendChildCompat(node, c));
      return node;
    };
    const pillEl = (cls, txt, tip) =>
      el('span', { className: 'pill ' + (cls || 'pill-muted'), text: txt, attrs: tip ? { title: tip } : null });
    return { el: el, svgEl: svgEl, pillEl: pillEl };
  }

  function renderChartSection(h, committed, scopePrefix) {
    const series = computeChartSeries(committed);
    const chartTitleId = scopePrefix + '-chart-heading';
    const wrap = h.el('figure', { className: 'dc-chart-wrap', attrs: { 'aria-labelledby': chartTitleId } }, [
      h.el('div', { className: 'dc-chart-header' }, [
        h.el('h3', { id: chartTitleId, className: 'dc-section-title', text: 'Active / Pending / Draining vs Useful Ready Work' }),
        h.el('div', { className: 'dc-chart-legend' }, [
          h.pillEl('pill-ok', 'Active'),
          h.pillEl('pill-active', 'Pending'),
          h.pillEl('pill-warn', 'Draining'),
          h.pillEl('pill-info', 'Ready work'),
        ]),
      ]),
    ]);
    if (series.length === 0) {
      appendChildCompat(wrap, h.el('figcaption', {
        className: 'empty-hint',
        text: committed.available ? 'No timeline samples recorded yet (0 turns).' : 'Timeline paused because native turn loop is unavailable.',
      }));
      return wrap;
    }

    const maxY = series.reduce((m, pt) => Math.max(m, pt.active + pt.starting + pt.draining, pt.ready_work_count, pt.target_active), 1);
    const W = 360;
    const H = 96;
    const pad = 8;
    const innerH = H - pad * 2;
    const stepW = (W - pad * 2) / Math.max(1, series.length);
    const barW = Math.max(3, Math.min(20, stepW * 0.6));
    const svgChildren = [];
    const readyPts = [];
    const targetPts = [];

    series.forEach((pt, i) => {
      const cx = pad + i * stepW + stepW * 0.5;
      const bx = cx - barW * 0.5;
      let curY = H - pad;
      [
        [pt.active, 'dc-bar-active'],
        [pt.starting, 'dc-bar-pending'],
        [pt.draining, 'dc-bar-draining'],
      ].forEach(([val, cls]) => {
        const segH = (val / maxY) * innerH;
        if (segH <= 0) return;
        curY -= segH;
        svgChildren.push(h.svgEl('rect', {
          x: bx.toFixed(1), y: curY.toFixed(1), width: barW.toFixed(1), height: segH.toFixed(1), class: cls,
        }));
      });
      readyPts.push(cx.toFixed(1) + ',' + (H - pad - (pt.ready_work_count / maxY) * innerH).toFixed(1));
      targetPts.push(cx.toFixed(1) + ',' + (H - pad - (pt.target_active / maxY) * innerH).toFixed(1));
    });

    const toPoly = (pts) => (pts.length === 1 ? pts[0] + ' ' + (W - pad) + ',' + pts[0].split(',')[1] : pts.join(' '));
    svgChildren.push(h.svgEl('polyline', { fill: 'none', 'stroke-width': '2', points: toPoly(readyPts), class: 'dc-line-ready' }));
    svgChildren.push(h.svgEl('polyline', { fill: 'none', 'stroke-width': '1.5', 'stroke-dasharray': '3,3', points: toPoly(targetPts), class: 'dc-line-target' }));

    appendChildCompat(wrap, h.svgEl('svg', { viewBox: '0 0 ' + W + ' ' + H, className: 'dc-chart-svg', 'aria-hidden': 'true', focusable: 'false' }, svgChildren));

    const latest = series[series.length - 1];
    appendChildCompat(wrap, h.el('figcaption', {
      className: 'dc-chart-caption',
      text: 'Latest: ' + latest.active + ' active · ' + latest.starting + ' pending launches · ' + latest.draining + ' draining · ' +
        latest.ready_work_count + ' useful ready work · ' + latest.eligible_review_count + ' eligible reviews · target ' +
        latest.target_active + ' (' + series.length + ' samples shown).',
    }));

    const rows = series.slice(-6).reverse().map((pt) => h.el('li', {
      text: 'Seq #' + pt.seq + ': ' + pt.active + ' active, ' + pt.starting + ' pending, ' + pt.draining + ' draining, ' +
        pt.ready_work_count + ' ready, target ' + pt.target_active,
    }));
    appendChildCompat(wrap, h.el('details', { className: 'dc-chart-details' }, [
      h.el('summary', { text: 'Timeline numeric summary (' + rows.length + ' latest)' }),
      h.el('ul', { className: 'dc-chart-list' }, rows),
    ]));
    return wrap;
  }

  function renderDispositionsGrid(h, disps, dense) {
    return h.el('div', {
      className: dense ? 'dc-disp-strip' : 'dc-disp-grid',
      attrs: { role: 'list', 'aria-label': 'Eight evaluation checks' },
    }, disps.map((d) => {
      const pillCls = DISPOSITION_PILLS[d.status] || 'pill-err';
      if (dense) {
        return h.el('span', {
          className: 'pill ' + pillCls + ' dc-disp-chip',
          attrs: { role: 'listitem', title: d.label + ': ' + d.status + ' (' + d.reason + ') - ' + d.summary },
          text: d.label + ': ' + d.status,
        });
      }
      const meta = [d.reason];
      if (d.limiting_dimension) meta.push('limit: ' + d.limiting_dimension);
      if (d.reused_from_snapshot_id) meta.push('reused: ' + d.reused_from_snapshot_id);
      const refsText = d.evidence_refs.map((r) => r.kind + ':' + r.ref_id).join(', ');
      return h.el('div', { className: 'dc-disp-cell', attrs: { role: 'listitem' } }, [
        h.el('div', { className: 'dc-disp-head' }, [h.el('strong', { text: d.label }), h.pillEl(pillCls, d.status, d.reason)]),
        h.el('div', { className: 'dc-disp-meta mono', text: meta.join(' · ') }),
        h.el('div', { className: 'dc-disp-sum', text: d.summary }),
        refsText ? h.el('div', { className: 'dc-disp-refs mono', text: 'Refs: ' + refsText }) : null,
      ]);
    }));
  }

  function renderTurnDetailBody(h, card, detailEntry, onRetryDetail) {
    const body = h.el('div', { className: 'dc-detail-body' });
    if (detailEntry && detailEntry.loading) {
      appendChildCompat(body, h.el('div', { className: 'inline-banner', text: 'Loading full turn disposition and outcome detail...' }));
    }
    if (detailEntry && detailEntry.error) {
      appendChildCompat(body, h.el('div', { className: 'inline-banner' }, [
        h.el('span', { text: 'Detail load error: ' + detailEntry.error + ' ' }),
        typeof onRetryDetail === 'function'
          ? h.el('button', { className: 'btn-ghost btn-sm', text: 'Retry detail (' + card.decision_id + ')', onClick: () => onRetryDetail(card.decision_id) })
          : null,
      ]));
    }

    const detail = detailEntry && detailEntry.data ? detailEntry.data : null;
    appendChildCompat(body, h.el('h4', { className: 'dc-subhead', text: 'Eight Evaluation Checks' }));
    appendChildCompat(body, renderDispositionsGrid(h, detail ? detail.dispositions : card.dispositions, false));

    const whyText = (detail && (detail.why_not_expanded || detail.no_change_explanation)) ||
      card.why_not_expanded || card.unused_slots_explanation ||
      (card.additional_openings > 0
        ? card.additional_openings + ' additional openings left unallocated; see workforce/blocker checks.'
        : 'All eligible parallel capacity accounted for.');

    appendChildCompat(body, h.el('div', { className: 'kv-grid dc-why-grid' }, [
      h.el('div', { className: 'kv-k', text: 'Why expand / pause' }),
      h.el('div', { className: 'kv-v', text: whyText }),
      h.el('div', { className: 'kv-k', text: 'Blockers' }),
      h.el('div', {
        className: 'kv-v tnum',
        text: formatBlockersMap(card.blocker_counts) +
          (card.split_candidate_count > 0 ? ' · ' + card.split_candidate_count + ' split candidates (unapproved until join)' : ''),
      }),
      h.el('div', { className: 'kv-k', text: 'Target active' }),
      h.el('div', { className: 'kv-v tnum', text: card.target_active + ' (' + card.additional_openings + ' additional openings)' }),
    ]));

    if (detail) {
      appendChildCompat(body, h.el('h4', {
        className: 'dc-subhead',
        text: 'Authorized Actions (' + detail.actions.length + ')' + (detail.actions_truncated ? ' · truncated' : ''),
      }));
      if (detail.actions.length === 0) {
        appendChildCompat(body, h.el('div', {
          className: 'empty-hint',
          text: detail.no_change_reason
            ? 'No actions (' + detail.no_change_reason + '): ' + (detail.no_change_explanation || 'state unchanged.')
            : 'No actions emitted on this turn.',
        }));
      } else {
        appendChildCompat(body, h.el('ul', { className: 'dc-detail-list' }, detail.actions.map((a) => h.el('li', { className: 'dc-action-row' }, [
          h.pillEl(a.status === 'rejected' || a.status === 'stale' ? 'pill-err' : 'pill-info', a.kind + ' · ' + a.status),
          h.el('span', { className: 'mono', text: ' [' + a.dimension + ' · ' + a.authority_mode + '] ' + a.reason }),
          h.el('span', { text: ' — ' + a.summary }),
          a.receipt_ref ? h.el('span', { className: 'mono', text: ' (receipt: ' + a.receipt_ref + ')' }) : null,
        ]))));
      }

      appendChildCompat(body, h.el('h4', {
        className: 'dc-subhead',
        text: 'Observed Outcomes (' + detail.outcomes.length + ', forecasts separated)' + (detail.outcomes_truncated ? ' · truncated' : ''),
      }));
      if (detail.forecasts_excluded > 0) {
        appendChildCompat(body, h.el('div', {
          className: 'inline-banner',
          text: detail.forecasts_excluded + ' forecast / predicted entries strictly excluded from observed outcomes.',
        }));
      }
      if (detail.outcomes.length === 0) {
        appendChildCompat(body, h.el('div', {
          className: 'empty-hint',
          text: card.outcome_summary || 'Pending dispatch receipts; no verified observed outcomes yet.',
        }));
      } else {
        appendChildCompat(body, h.el('ul', { className: 'dc-detail-list' }, detail.outcomes.map((o) => {
          const vp = o.verified_progress;
          const progTxt = vp.accepted_outputs + ' accepted · ' + vp.verified_checkpoints + ' checkpoints · ' + vp.unlocked_dependencies + ' unlocked';
          const usageTxt = o.observed_usage && o.observed_usage.known
            ? 'CPU ' + o.observed_usage.peak_cpu_milli + 'm · RAM ' + o.observed_usage.peak_memory_mib + ' MiB'
            : 'Usage unknown';
          return h.el('li', { className: 'dc-outcome-row' }, [
            h.pillEl(o.status === 'verified_progress' ? 'pill-ok' : 'pill-warn', o.status),
            h.el('span', { className: 'mono', text: ' ' + o.outcome_id + ' (' + o.policy_version + (o.workload_class ? ' · ' + o.workload_class : '') + ') ' }),
            h.el('span', { text: progTxt + ' · ' + usageTxt }),
          ]);
        })));
      }
    } else if (card.action_summary.length > 0) {
      appendChildCompat(body, h.el('h4', { className: 'dc-subhead', text: 'Action Summary' }));
      appendChildCompat(body, h.el('ul', { className: 'dc-detail-list' }, card.action_summary.map((line) => h.el('li', { text: line }))));
    }

    const preText = (detail && detail.rendered_text) || card.rendered_text;
    if (preText) {
      appendChildCompat(body, h.el('h4', { className: 'dc-subhead', text: 'Operator Decision Card Snapshot' }));
      appendChildCompat(body, h.el('pre', { className: 'output-pre dc-card-pre', text: preText }));
    }
    return body;
  }

  function renderOverviewSummary(h, committed) {
    const missedFmt = formatMissedMetric(committed.missed_parallelism);
    const latest = committed.latest_card;
    const poolTxt = committed.pool && committed.pool.known
      ? committed.pool.pool_label + ' · epoch ' + committed.pool.owner_epoch + ' · ' + committed.pool.free_cpu_milli + 'm CPU · ' +
        committed.pool.free_memory_mib + ' MiB free' + (committed.pool.cordoned ? ' · CORDONED (' + (committed.pool.cordon_reason || 'cordoned') + ')' : '')
      : 'Pool capacity unknown';
    return h.el('div', { className: 'h-metrics dc-overview-metrics' }, [
      h.el('div', { className: 'dc-metric' }, [
        h.el('span', { className: 'kv-k', text: 'Missed Parallelism' }),
        h.pillEl(missedFmt.pillClass, missedFmt.label, missedFmt.detail),
        h.el('div', { className: 'dc-metric-sub', text: missedFmt.detail }),
      ]),
      h.el('div', { className: 'dc-metric' }, [
        h.el('span', { className: 'kv-k', text: 'Workforce Slots' }),
        h.el('span', {
          className: 'kv-v tnum',
          text: latest
            ? latest.active + ' active · ' + latest.pending_launches + ' pending · ' + latest.draining + ' draining · ' + latest.additional_openings + ' openings'
            : '0 turns recorded',
        }),
      ]),
      h.el('div', { className: 'dc-metric' }, [
        h.el('span', { className: 'kv-k', text: 'Pool Headroom' }),
        h.el('span', { className: 'kv-v tnum', text: poolTxt }),
      ]),
    ]);
  }

  function renderCardArticle(h, card, isExpanded, scopePrefix, detailEntry, onSelect, onRetryDetail, registerBtn) {
    const detailId = scopePrefix + '-detail-' + safeDomToken(card.decision_id);
    const toggleBtn = h.el('button', {
      className: 'btn-ghost btn-sm dc-card-toggle',
      attrs: { 'aria-expanded': isExpanded ? 'true' : 'false', 'aria-controls': detailId, 'data-decision-id': card.decision_id },
      text: 'Turn #' + card.turn_sequence + ' · ' + card.decision_id + ' · ' + card.phase + (isExpanded ? ' (collapse)' : ' (inspect)'),
      onClick: () => onSelect(isExpanded ? '' : card.decision_id),
    });
    registerBtn(card.decision_id, toggleBtn);

    const kpiLine = card.active + ' active · ' + card.additional_openings + ' additional openings · ' + card.pending_launches +
      ' starts pending · ' + card.draining + ' draining · ' + card.ready_work_count + ' ready (' + card.eligible_review_count +
      ' reviews) -> target ' + card.target_active;

    return h.el('article', {
      className: 'stripe-card ' + (CARD_STRIPE_BY_STATUS[card.overall_status] || 'stripe-muted') + ' dc-card',
      attrs: { role: 'listitem', 'data-decision-id': card.decision_id },
    }, [
      h.el('div', { className: 'dc-card-head' }, [
        toggleBtn,
        h.el('div', { className: 'dc-card-pills' }, [
          h.pillEl('pill-muted', card.policy_version),
          card.has_unknown_checks ? h.pillEl('pill-err', 'unknown check') : null,
          card.total_blockers > 0 ? h.pillEl('pill-warn', card.total_blockers + ' blockers') : null,
          card.fallback ? h.pillEl('pill-warn', 'fallback') : null,
        ]),
      ]),
      h.el('div', { className: 'dc-card-kpis tnum', text: kpiLine }),
      card.why_not_expanded ? h.el('div', { className: 'dc-card-why', text: 'Why: ' + card.why_not_expanded }) : null,
      h.el('div', { className: 'dc-card-outcome', text: 'Outcome: ' + card.outcome_summary }),
      renderDispositionsGrid(h, card.dispositions, true),
      isExpanded
        ? h.el('div', { id: detailId, className: 'dc-detail-panel' }, [renderTurnDetailBody(h, card, detailEntry, onRetryDetail)])
        : h.el('div', { id: detailId, className: 'dc-detail-panel hidden', hidden: true }),
    ]);
  }

  function create(container, opts) {
    if (!container) throw new Error('decisionCards.create requires a DOM container');
    const options = opts || {};
    const doc = getDoc(container);
    if (!doc) throw new Error('decisionCards.create requires document');

    const scopePrefix = 'dc-' + safeDomToken(options.swarmId || 'local');
    const detailCache = new Map();
    const controlRefs = {};
    const hooks = options._testHooks || {};

    const state = {
      swarmId: options.swarmId ? String(options.swarmId) : '',
      committed: null,
      selectedDecisionId: '',
      filterMode: 'all',
      visibleLimit: DEFAULT_PAGE_SIZE,
      loading: false,
      error: '',
      statusText: '',
      reqSeq: 0,
      detailSeq: 0,
      destroyed: false,
    };

    function setCacheDetail(id, entry) {
      if (detailCache.has(id)) detailCache.delete(id);
      detailCache.set(id, entry);
      while (detailCache.size > MAX_DETAIL_CACHE) detailCache.delete(detailCache.keys().next().value);
    }

    function filteredCards(committed) {
      if (!committed || !Array.isArray(committed.cards)) return [];
      if (state.filterMode === 'attention') {
        return committed.cards.filter((c) => c.has_unknown_checks || c.total_blockers > 0 || c.blocked_dimensions.length > 0 || c.fallback);
      }
      return committed.cards;
    }

    function renderDOM(focusTargetId) {
      if (state.destroyed) return;
      const h = createDomHelper(doc);
      const committed = state.committed;
      const section = h.el('section', { className: 'dc-aux-root', attrs: { 'aria-label': 'Native Turn Loop Decision Cards' } }, [
        h.el('div', { className: 'dc-header-row' }, [
          h.el('h2', { className: 'dc-title', text: 'Turn Decision Cards' }),
          h.el('div', { className: 'dc-badges' }, [
            h.pillEl('pill-muted', 'READ-ONLY · NO WAKES', 'Operator read-only view; causes zero wakes, zero model calls, and zero capacity grants.'),
            committed && committed.history_bounded ? h.pillEl('pill-info', 'Bounded ' + committed.cards.length + '/' + committed.retained_turn_cap) : null,
            committed && committed.forecasts_excluded > 0 ? h.pillEl('pill-ok', committed.forecasts_excluded + ' forecasts excluded') : null,
            committed && committed.held_out_excluded > 0 ? h.pillEl('pill-ok', committed.held_out_excluded + ' held-out excluded') : null,
          ]),
        ]),
        h.el('div', { className: 'dc-live-status', attrs: { role: 'status', 'aria-live': 'polite' }, text: state.statusText }),
        state.error ? h.el('div', { className: 'inline-banner dc-error-banner', attrs: { role: 'alert' }, text: state.error }) : null,
      ]);

      if (!committed) {
        appendChildCompat(section, h.el('div', {
          className: 'empty-hint',
          text: state.loading ? 'Loading turn decision cards...' : 'No turn decision cards staged yet.',
        }));
        replaceChildrenCompat(container, [section]);
        return;
      }

      if (!committed.available) {
        appendChildCompat(section, h.el('div', { className: 'stripe-card stripe-muted dc-unavailable-card' }, [
          h.el('h3', { className: 'dc-section-title', text: 'Native Turn Loop Unavailable' }),
          h.el('p', {
            text: 'State is unavailable (' + (committed.unavailable_reason || 'native_turn_loop_disabled') +
              '), which is distinct from zero turns. No missed-parallelism intervals are assumed zero.',
          }),
        ]));
      }

      appendChildCompat(section, renderOverviewSummary(h, committed));

      if (committed.coverage_gaps.length > 0) {
        appendChildCompat(section, h.el('div', { className: 'dc-coverage-wrap' }, [
          h.el('h3', { className: 'dc-section-title', text: 'Runtime Coverage Matrix' }),
          h.el('div', { className: 'dc-coverage-pills' }, committed.coverage_gaps.map((g) => {
            const msg = g.runtime + '/' + g.role + ': ' +
              (g.coverage_gap ? 'gap (' + (g.gap_reason || g.missing_boundaries.join(', ') || 'missing_hooks') + ')' : g.evaluated_all_eight + '/' + g.observed_turns + ' all-8');
            return h.pillEl(g.coverage_gap ? 'pill-warn' : 'pill-ok', msg, g.adapter_mode ? 'adapter: ' + g.adapter_mode : '');
          })),
        ]));
      }

      const evictedTotal = committed.evicted_turn_count + committed.client_evicted_count;
      if (committed.delta_truncated || committed.timeline_truncated || evictedTotal > 0) {
        appendChildCompat(section, h.el('div', {
          className: 'inline-banner dc-bounded-notice',
          text: 'Bounded history active' + (evictedTotal > 0 ? ': ' + evictedTotal + ' older turns evicted.' : '.') +
            (committed.delta_truncated ? ' Delta resynced from bounded window.' : ''),
        }));
      }

      appendChildCompat(section, renderChartSection(h, committed, scopePrefix));

      const allCards = committed.cards;
      const attentionCount = allCards.filter((c) => c.has_unknown_checks || c.total_blockers > 0 || c.blocked_dimensions.length > 0 || c.fallback).length;
      appendChildCompat(section, h.el('div', { className: 'dc-toolbar' }, [
        h.el('h3', { className: 'dc-section-title', text: 'Decision History' }),
        h.el('div', { className: 'dc-filter-group' }, [
          h.el('button', { className: 'btn-ghost btn-sm', attrs: { 'aria-pressed': state.filterMode === 'all' ? 'true' : 'false' }, text: 'All turns (' + allCards.length + ')', onClick: () => setFilter('all') }),
          h.el('button', { className: 'btn-ghost btn-sm', attrs: { 'aria-pressed': state.filterMode === 'attention' ? 'true' : 'false' }, text: 'Unknown / Blocked (' + attentionCount + ')', onClick: () => setFilter('attention') }),
          typeof options.onRefresh === 'function' || typeof options.fetchOverview === 'function'
            ? h.el('button', {
                className: 'btn-ghost btn-sm',
                attrs: state.loading ? { 'aria-busy': 'true', disabled: 'disabled' } : null,
                text: state.loading ? 'Refreshing...' : 'Refresh',
                onClick: () => { refresh(); },
              })
            : null,
        ]),
      ]));

      const shownList = filteredCards(committed);
      if (shownList.length === 0) {
        appendChildCompat(section, h.el('div', {
          className: 'empty-hint',
          text: state.filterMode === 'attention'
            ? 'No turns currently have unknown checks or blockers.'
            : (committed.available ? 'No turn decision cards recorded yet (0 turns).' : 'Turn history unavailable while turn loop is disabled.'),
        }));
      } else {
        const listEl = h.el('div', { className: 'dc-cards-list', attrs: { role: 'list' } }, shownList.slice(0, state.visibleLimit).map((card) =>
          renderCardArticle(h, card, state.selectedDecisionId === card.decision_id, scopePrefix, detailCache.get(card.decision_id), selectTurn, hydrateDetail, (id, btn) => {
            controlRefs[id] = btn;
          })
        ));
        appendChildCompat(section, listEl);

        if (shownList.length > DEFAULT_PAGE_SIZE) {
          appendChildCompat(section, h.el('div', { className: 'list-window-foot' }, [
            state.visibleLimit < shownList.length
              ? h.el('button', { className: 'btn-ghost btn-sm', text: 'Show more (' + Math.min(PAGE_STEP, shownList.length - state.visibleLimit) + ' older)', onClick: () => showMore() })
              : null,
            state.visibleLimit > DEFAULT_PAGE_SIZE
              ? h.el('button', { className: 'btn-ghost btn-sm', text: 'Show fewer', onClick: () => showLess() })
              : null,
          ]));
        }
      }

      if (typeof section.addEventListener === 'function') {
        section.addEventListener('keydown', (ev) => {
          if (ev && ev.key === 'Escape' && state.selectedDecisionId) {
            const prevId = state.selectedDecisionId;
            state.selectedDecisionId = '';
            state.statusText = 'Collapsed turn ' + prevId + '.';
            renderDOM(prevId);
          }
        });
      }

      replaceChildrenCompat(container, [section]);
      if (focusTargetId && controlRefs[focusTargetId] && typeof controlRefs[focusTargetId].focus === 'function') {
        controlRefs[focusTargetId].focus();
      }
    }

    function commitStageCandidate(rawPayload, commitOpts) {
      const cOpts = commitOpts || {};
      const expectedSeq = cOpts.reqSeq !== undefined ? cOpts.reqSeq : state.reqSeq;
      const expectedScope = cOpts.swarmId !== undefined ? String(cOpts.swarmId) : state.swarmId;
      if (state.destroyed || expectedSeq !== state.reqSeq || expectedScope !== state.swarmId) {
        return { committed: false, reason: 'stale_or_destroyed' };
      }
      // Pre-visibility: validate, redact, normalize & bound strictly before swapping committed state.
      const normalized = normalizePayload(rawPayload, cOpts.replace ? null : state.committed);
      if (typeof hooks.beforeCommit === 'function') hooks.beforeCommit(normalized);

      const prev = state.committed;
      const unchanged = Boolean(
        prev && prev.available === normalized.available && prev.revision === normalized.revision &&
        prev.cards.length === normalized.cards.length &&
        (prev.cards[0]?.decision_id || '') === (normalized.cards[0]?.decision_id || '') &&
        (prev.cards[0]?.seq || 0) === (normalized.cards[0]?.seq || 0) &&
        prev.timeline.length === normalized.timeline.length && prev.missed_parallelism.known_interval_count === normalized.missed_parallelism.known_interval_count
      );

      // Invalidate any cached TurnDetail whose card.seq advanced from in-place action/outcome updates.
      let invalidatedSelected = false;
      normalized.cards.forEach((c) => {
        if (!c || !c.decision_id || !detailCache.has(c.decision_id)) return;
        const cached = detailCache.get(c.decision_id);
        if (cached && cached.data && c.seq > cached.data.seq) {
          detailCache.delete(c.decision_id);
          if (c.decision_id === state.selectedDecisionId) invalidatedSelected = true;
        }
      });

      // Visibility commit point.
      state.committed = normalized;
      state.error = '';
      if (state.selectedDecisionId && !normalized.cards.some((c) => c.decision_id === state.selectedDecisionId)) {
        state.selectedDecisionId = '';
        invalidatedSelected = false;
      }
      state.statusText = normalized.available
        ? (unchanged ? 'Turn decision cards up to date (rev ' + normalized.revision + ').' : 'Updated ' + normalized.cards.length + ' turn decision cards (rev ' + normalized.revision + ').')
        : 'Native turn loop unavailable (' + normalized.unavailable_reason + ').';

      if (typeof hooks.afterCommitBeforeDOM === 'function') hooks.afterCommitBeforeDOM(state.committed);
      renderDOM();
      if (invalidatedSelected && state.selectedDecisionId) hydrateDetail(state.selectedDecisionId);
      return { committed: true, duplicate: unchanged, revision: normalized.revision };
    }

    function stage(rawPayload, stageOpts) {
      if (state.destroyed) return { committed: false, reason: 'destroyed' };
      const nextSeq = ++state.reqSeq;
      try {
        return commitStageCandidate(rawPayload, Object.assign({}, stageOpts || {}, { reqSeq: nextSeq }));
      } catch (err) {
        state.error = err && err.message ? err.message : String(err);
        state.statusText = 'Rejected unsafe or invalid decision card update; showing previous snapshot.';
        renderDOM();
        return { committed: false, error: state.error };
      }
    }

    async function hydrateDetail(decisionId) {
      if (!decisionId || typeof options.fetchDetail !== 'function' || state.destroyed) return null;
      const dSeq = ++state.detailSeq;
      const targetSwarm = state.swarmId;
      setCacheDetail(decisionId, { loading: true, data: detailCache.get(decisionId)?.data || null, error: '' });
      renderDOM();
      try {
        const raw = await options.fetchDetail(decisionId, targetSwarm);
        if (state.destroyed || dSeq !== state.detailSeq || targetSwarm !== state.swarmId) return null;
        const clean = normalizeDetailPayload(raw);
        if (typeof hooks.beforeDetailCommit === 'function') hooks.beforeDetailCommit(clean);
        setCacheDetail(decisionId, { loading: false, data: clean, error: '' });
        state.statusText = 'Loaded detail for turn ' + decisionId + '.';
        renderDOM();
        return clean;
      } catch (err) {
        if (state.destroyed || dSeq !== state.detailSeq || targetSwarm !== state.swarmId) return null;
        setCacheDetail(decisionId, { loading: false, data: detailCache.get(decisionId)?.data || null, error: err && err.message ? err.message : String(err) });
        state.statusText = 'Detail hydration failed for ' + decisionId + '.';
        renderDOM();
        return null;
      }
    }

    async function refresh(refreshOpts) {
      if (state.destroyed) return { committed: false, reason: 'destroyed' };
      if (typeof options.fetchOverview !== 'function') {
        if (typeof options.onRefresh === 'function') options.onRefresh();
        return { committed: false, reason: 'no_fetcher' };
      }
      const rSeq = ++state.reqSeq;
      const targetSwarm = state.swarmId;
      const sinceSeq = refreshOpts && refreshOpts.full ? 0 : (state.committed ? state.committed.revision : 0);
      state.loading = true;
      renderDOM();
      try {
        const raw = await options.fetchOverview({ swarmId: targetSwarm, sinceSeq: sinceSeq });
        if (state.destroyed || rSeq !== state.reqSeq || targetSwarm !== state.swarmId) return { committed: false, reason: 'superseded' };
        state.loading = false;
        return commitStageCandidate(raw, { reqSeq: rSeq, swarmId: targetSwarm, replace: sinceSeq === 0 });
      } catch (err) {
        if (state.destroyed || rSeq !== state.reqSeq || targetSwarm !== state.swarmId) return { committed: false, reason: 'superseded' };
        state.loading = false;
        state.error = err && err.message ? err.message : String(err);
        state.statusText = 'Refresh failed; preserving previous snapshot.';
        renderDOM();
        return { committed: false, error: state.error };
      }
    }

    function selectTurn(decisionId) {
      const nextId = cleanLabel(decisionId, '');
      state.selectedDecisionId = (!nextId || nextId === state.selectedDecisionId) ? '' : nextId;
      state.statusText = state.selectedDecisionId ? 'Expanded turn ' + state.selectedDecisionId + '.' : 'Collapsed turn detail.';
      if (state.selectedDecisionId) {
        const cardsList = (state.committed && state.committed.cards) || [];
        const selectedCard = cardsList.find((c) => c.decision_id === state.selectedDecisionId);
        const cached = detailCache.get(state.selectedDecisionId);
        const stale = Boolean(cached && cached.data && selectedCard && selectedCard.seq > cached.data.seq);
        if (stale) detailCache.delete(state.selectedDecisionId);
        renderDOM();
        if (!cached || !cached.data || stale) hydrateDetail(state.selectedDecisionId);
        return;
      }
      renderDOM();
    }

    function setFilter(mode) {
      state.filterMode = mode === 'attention' ? 'attention' : 'all';
      const cnt = filteredCards(state.committed).length;
      state.statusText = state.filterMode === 'attention' ? 'Showing ' + cnt + ' unknown or blocked turns.' : 'Showing all ' + cnt + ' turns.';
      renderDOM();
    }

    function showMore() { state.visibleLimit += PAGE_STEP; renderDOM(); }
    function showLess() { state.visibleLimit = DEFAULT_PAGE_SIZE; renderDOM(); }

    function setScope(nextSwarmId) {
      const next = nextSwarmId ? String(nextSwarmId) : '';
      if (next === state.swarmId) return;
      state.reqSeq++;
      state.detailSeq++;
      state.swarmId = next;
      state.committed = null;
      state.selectedDecisionId = '';
      state.error = '';
      state.loading = false;
      detailCache.clear();
      renderDOM();
    }

    function clear() {
      state.reqSeq++;
      state.detailSeq++;
      state.committed = null;
      state.selectedDecisionId = '';
      state.error = '';
      state.loading = false;
      state.statusText = '';
      detailCache.clear();
      replaceChildrenCompat(container, []);
    }

    function destroy() { clear(); state.destroyed = true; }

    if (options.initialPayload) stage(options.initialPayload);

    return {
      stage: stage, refresh: refresh, selectTurn: selectTurn, setFilter: setFilter,
      showMore: showMore, showLess: showLess, setScope: setScope, clear: clear, destroy: destroy,
      getState: () => ({
        swarmId: state.swarmId, committed: state.committed, selectedDecisionId: state.selectedDecisionId,
        filterMode: state.filterMode, visibleLimit: state.visibleLimit, loading: state.loading,
        error: state.error, detailCacheSize: detailCache.size,
      }),
    };
  }

  const attachedByContainer = typeof WeakMap === 'function' ? new WeakMap() : null;

  function attach(container, opts) {
    if (!container) return null;
    if (attachedByContainer && attachedByContainer.has(container)) {
      const existing = attachedByContainer.get(container);
      if (opts && opts.swarmId !== undefined) existing.setScope(opts.swarmId);
      if (opts && opts.initialPayload) existing.stage(opts.initialPayload);
      return existing;
    }
    const ctrl = create(container, opts);
    if (attachedByContainer) attachedByContainer.set(container, ctrl);
    return ctrl;
  }

  function render(container, payload, opts) {
    if (!container) return null;
    if (payload === null || payload === undefined) {
      if (attachedByContainer && attachedByContainer.has(container)) attachedByContainer.get(container).clear();
      else replaceChildrenCompat(container, []);
      return null;
    }
    const ctrl = attach(container, opts);
    ctrl.stage(payload, { replace: true });
    return ctrl;
  }

  function exampleFivePlusSixty() {
    return {
      schema_version: SCHEMA_VERSION, available: true, read_only: true, swarm_cohort: 'cohort-demo-5p60',
      revision: 147, history_bounded: true, history_limit: 50, retained_turn_count: 1, retained_turn_cap: 256,
      forecasts_excluded: 0, held_out_excluded: 0,
      missed_parallelism: {
        total_missed_task_seconds: 0, exact_missed_task_seconds: 0, lower_bound_missed_task_seconds: 0,
        contains_lower_bound: false, known_interval_count: 1, known_interval_seconds: 10,
        unknown_interval_count: 0, unknown_interval_seconds: 0, has_unknown_gaps: false, max_latent_split_count: 4,
      },
      pool: {
        known: true, pool_label: 'pool-local-1', owner_epoch: 1, pool_rev: 10,
        running_count: 5, starting_count: 0, draining_count: 0, queued_count: 0, quarantined_count: 0,
        free_cpu_milli: 70000, free_memory_mib: 143360, pressure: {},
      },
      timeline: [{
        seq: 147, observed_at: '2026-12-20T00:00:02Z', phase: 'post_turn', active: 5, starting: 0, draining: 0,
        additional_openings: 60, target_active: 30, ready_work_count: 24, eligible_review_count: 6, evaluation_latency_ms: 1.0,
      }],
      cards: [{
        seq: 147, decision_id: 'dec-5p60-1b', turn_sequence: 147, phase: 'post_turn', policy_version: 'cogitamus-v5',
        active: 5, pending_launches: 0, draining: 0, additional_openings: 60, ready_work_count: 24, eligible_review_count: 6,
        target_active: 30, action_count: 2, outcome_summary: 'Pending dispatch receipts; not yet 30 active',
        why_not_expanded: '35 additional openings remain idle because only 19 independent tasks and 6 eligible reviews are ready; 3 tasks wait on input dependencies and 2 have workspace conflicts',
        total_blockers: 5, evaluated_at: '2026-12-20T00:00:02Z',
        card: {
          decision_id: 'dec-5p60-1b', turn_sequence: 147, phase: 'post_turn', policy_version: 'cogitamus-v5',
          workforce: { desired: 30, admitted: 5, starting: 0, active: 5, parked: 0, draining: 0, additional_openings: 60, max_member_slots: 65 },
          ready_work_count: 24, eligible_review_count: 6, split_candidate_count: 4, target_active: 30,
          blocker_counts: { waiting_dependency: 3, workspace_conflict: 2 },
          unused_slots_explanation: '35 additional openings remain idle because only 19 independent tasks and 6 eligible reviews are ready; 3 tasks wait on input dependencies and 2 have workspace conflicts',
          outcome_summary: 'Pending dispatch receipts; not yet 30 active',
          action_summary: ['19 work assignments + 6 independent reviews'],
          dispositions: {
            workforce: { dimension: 'workforce', status: 'act', reason: 'ok', summary: 'activate 19 workers and 6 independent reviewers for 30 active' },
            graph: { dimension: 'graph', status: 'keep', reason: 'no_change', summary: '4 split candidates noted; children not counted before commit' },
            progress: { dimension: 'progress', status: 'keep', reason: 'ok', summary: 'verified progress active' },
            resources: { dimension: 'resources', status: 'keep', reason: 'ok', summary: 'capacity fits' },
            models: { dimension: 'models', status: 'keep', reason: 'no_change', summary: 'model tiers fit' },
            verification: { dimension: 'verification', status: 'act', reason: 'ok', summary: 'start 6 eligible independent reviews in parallel' },
            cooperation: { dimension: 'cooperation', status: 'keep', reason: 'no_change', summary: 'no waiting sibling swarms' },
            completion: { dimension: 'completion', status: 'keep', reason: 'no_change', summary: 'goal work in progress' },
          },
        },
      }],
    };
  }

  const api = {
    SCHEMA_VERSION: SCHEMA_VERSION, MAX_RETAINED_CARDS: MAX_RETAINED_CARDS,
    MAX_TIMELINE_POINTS: MAX_TIMELINE_POINTS, MAX_DETAIL_CACHE: MAX_DETAIL_CACHE,
    DEFAULT_PAGE_SIZE: DEFAULT_PAGE_SIZE, EIGHT_DIMENSIONS: EIGHT_DIMENSIONS.slice(),
    create: create, attach: attach, render: render, exampleFivePlusSixty: exampleFivePlusSixty,
    normalizePayload: normalizePayload, normalizeDetailPayload: normalizeDetailPayload,
    redactPublicText: redactPublicText, redactCardText: redactCardText,
    mergeBoundedCards: mergeBoundedCards, computeChartSeries: computeChartSeries,
  };

  N.decisionCards = api;
  if (N.swarm && typeof N.swarm === 'object') {
    if (typeof N.swarm.renderDecisionCards !== 'function') N.swarm.renderDecisionCards = api.render;
    if (typeof N.swarm.attachDecisionCards !== 'function') N.swarm.attachDecisionCards = api.attach;
  }
})(globalThis);
