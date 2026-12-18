(function (root) {
  'use strict';
  const N = (root.__nectere = root.__nectere || {});
  // Keep the recorded phase name distinct from the sound/colour used for it.
  const phases = {
    waiting_deps: ['waiting', 'Waiting on dependencies'],
    waiting_gate: ['waiting', 'Waiting on gate'],
    waiting_paths: ['waiting', 'Waiting on paths'],
    waiting_hold: ['waiting', 'On hold'],
    unclaimed: ['waiting', 'Ready'],
    active: ['running', 'Started'],
    reported: ['waiting', 'Reported'],
    reviewed: ['waiting', 'Reviewed'],
    accepted: ['completed', 'Accepted'],
    rejected: ['failed', 'Rejected'],
    incomplete: ['blocked', 'Incomplete'],
    blocked: ['blocked', 'Blocked'],
    skipped: ['skipped', 'Skipped'],
    superseded: ['skipped', 'Superseded'],
    bypassed: ['skipped', 'Bypassed'],
    cancelled: ['cancelled', 'Cancelled'],
  };

  const latePhases = new Set(['accepted', 'reported', 'reviewed', 'rejected']);
  const terminalStatuses = new Set(['completed', 'cancelled', 'pruned']);
  const receiptHexRe = /^[a-f0-9]{64}$/;
  const epochMemo = new Map();
  const EPOCH_MEMO_MAX = 2048;

  function epoch(value) {
    if (typeof value === 'number') return Number.isFinite(value) && value > 0 ? value : 0;
    if (typeof value !== 'string' || !value) return 0;
    if (value.charCodeAt(0) === 48 && value.startsWith('0001-01-01')) return 0; // Discard Go's zero time.
    const cached = epochMemo.get(value);
    if (cached !== undefined) return cached;
    const at = Date.parse(value);
    const res = Number.isFinite(at) && at > 0 ? at : 0;
    if (epochMemo.size >= EPOCH_MEMO_MAX) {
      let n = 0;
      for (const k of epochMemo.keys()) {
        epochMemo.delete(k);
        if (++n >= 512) break;
      }
    }
    epochMemo.set(value, res);
    return res;
  }

  // Only read public delivery metadata. Board posts omit the operation and
  // several actions may share one receipt, e.g. a batch of task creations.
  function addDeliveries(entries, nodes, events) {
    const ops = N.listenAudio?.opCodes || {};
    const seen = new Set();
    let partial = false;
    for (const [index, e] of entries.entries()) {
      const meta = e?.meta;
      if (!meta?.fari_root && !meta?.fari_op) continue;
      const op = meta.fari_op || 'board_post';
      const at = epoch(e.timestamp);
      if (!at || typeof op !== 'string' || !Object.hasOwn(ops, op)) {
        partial = true;
        continue;
      }
      // A shared receipt can span the edge of a rolling board window. Its
      // identity should survive the oldest row disappearing from that window.
      const receipt = meta.fari_root || meta.fari_id;
      const ref = typeof receipt === 'string' && receiptHexRe.test(receipt)
        ? receipt.slice(0, 12) + receipt.slice(-12)
        : Number.isSafeInteger(e.seq) ? e.seq : at + ':' + index;
      if (seen.has(receipt || ref)) continue;
      seen.add(receipt || ref);
      const label = op[0].toUpperCase() + op.slice(1).replace(/_/g, ' ');
      events.push({ key: 'fari:' + ref, at, id: ':fari', kind: 'fari', op, label });
    }
    if (seen.size) nodes.push({ id: ':fari', name: 'Fari', agent: '', kind: 'fari' });
    return partial;
  }

  // Swarm snapshots retain first milestones and the current phase, not a full
  // transition log. In particular a new lease replaces reports and reviews.
  // Never distribute cumulative phase durations over guessed intervals.
  function build(sw, entries = []) {
    const tasks = sw?.tasks || {};
    const ids = new Set(sw?.task_order || []);
    const extra = Object.keys(tasks).filter(id => !ids.has(id)).sort();
    for (const id of extra) ids.add(id);
    const nodes = [], events = [];
    let partial = false;
    for (const id of ids) {
      const t = Object.hasOwn(tasks, id) && tasks[id];
      if (!t) {
        partial = true;
        continue;
      }
      nodes.push({ id, name: t.name || id, agent: t.assignee || '' });
      const created = epoch(t.created_at);
      const ready = epoch(t.first_ready_at);
      const claimed = epoch(t.claimed_at);
      const reported = epoch(t.reported_at);
      if (t.generation > 1 || (!claimed && latePhases.has(t.status))) partial = true;
      const add = (at, phase, key = phase, label = phases[phase][1]) => {
        events.push({ at, id, key: id + ':' + key + ':' + at, kind: phases[phase][0], label });
      };
      if (created && created !== ready) add(created, 'unclaimed', 'created', 'Created');
      if (ready) add(ready, 'unclaimed');
      if (claimed) add(claimed, 'active');
      if (reported) add(reported, 'reported');
      let reviewed = 0;
      for (const [index, r] of (t.reviews || []).entries()) {
        const at = epoch(r?.timestamp);
        if (!at) {
          partial = true;
          continue;
        }
        add(at, 'reviewed', 'review:' + index, r.dissent ? 'Dissent' : 'Reviewed');
        reviewed = Math.max(reviewed, at);
      }

      const status = t.status;
      if (!Object.hasOwn(phases, status)) {
        partial = true;
        continue;
      }
      const receipt = t.lifecycle_receipt;
      const receiptAt = receipt?.to_status === status && (!receipt.task_name || receipt.task_name === id)
        && (!receipt.swarm_id || receipt.swarm_id === sw.swarm_id)
        ? epoch(receipt.timestamp) : 0;
      const phase = receiptAt || epoch(t.phase_entered_at);
      const known = { unclaimed: ready, active: claimed, reported, reviewed }[status];
      if (known && (!phase || phase === known || status === 'reviewed')) continue;
      // Old snapshots may only record when the current status was observed.
      // Keep its key stable when an unrelated edit moves updated_at forward.
      const at = phase || epoch(t.updated_at);
      if (!phase) partial = true;
      if (at < Math.max(created, ready, claimed, reported, reviewed)) {
        partial = true;
        continue;
      }
      if (at) {
        const [kind, label] = phases[status];
        if (kind === 'waiting' && created === at && !ready && !claimed && !reported && !reviewed) {
          events[events.length - 1].label = label;
          continue;
        }
        const key = id + ':' + status + ':' + (phase || 'observed');
        events.push({ key, at, id, kind, label });
      }
    }

    const incompleteBoard = addDeliveries(entries, nodes, events);
    // Stable sort keeps task_order and the order of milestones for events
    // that share a millisecond, including very short tasks.
    events.sort((a, b) => a.at - b.at);
    const first = events[0]?.at || 0;
    const last = events[events.length - 1]?.at || 0;
    const created = epoch(sw?.created_at);
    const start = created && first ? Math.min(created, first) : created || first;
    const terminal = terminalStatuses.has(sw?.status);
    const finished = epoch(sw?.pruned_at) || epoch(sw?.updated_at);
    const end = terminal ? Math.max(start, last, finished) : 0;
    if (!created || start < created || (terminal && (!finished || last > finished))) partial = true;
    return { start, end, nodes, events, partial: partial || incompleteBoard || sw?.board_seq > entries.length };
  }

  N.swarmTimeline = { build };
})(window);
