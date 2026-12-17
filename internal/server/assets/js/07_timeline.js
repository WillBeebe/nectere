(function (root) {
  'use strict';
  const N = (root.__nectere = root.__nectere || {});
  const labels = { running: 'Started', completed: 'Completed', failed: 'Failed', cancelled: 'Cancelled', skipped: 'Skipped' };

  function epoch(value) {
    const ms = Date.parse(value);
    return Number.isFinite(ms) && ms > 0 ? ms : 0;
  }

  function pipeline(run) {
    const nodes = [], events = [];
    const active = ['running', 'pending', 'cancelling'].includes(run.status);
    let partial = false;
    for (const n of run.nodes || []) {
      const id = n.id;
      nodes.push({ id, name: n.name || id, agent: n.agent, pending: n.status === 'pending' });
      for (const [index, step] of [...(n.previous || []), n].entries()) {
        const event = (at, kind) => ({ id, at, kind, key: id + ':' + index + ':' + kind, label: labels[kind] });
        const start = epoch(step.started_at), end = epoch(step.finished_at);
        const running = active && step === n && step.status === 'running';
        const finished = end && end >= start && step.status !== 'running' && Object.hasOwn(labels, step.status);
        if (start) {
          const began = event(start, 'running');
          // An interruption can leave only a start. Do not draw a bar all
          // the way to the next attempt or count it as still running.
          if (!finished && !running) {
            began.unknownEnd = true;
            partial = true;
          }
          events.push(began);
        }
        if (step.status === 'pending') continue;
        if (!start && ['running', 'completed'].includes(step.status)) partial = true;
        if (running) continue;
        if (finished) events.push(event(end, step.status));
        else partial = true;
      }
    }
    events.sort((a, b) => a.at - b.at);
    const first = events[0]?.at || 0, last = events[events.length - 1]?.at || 0;
    const created = epoch(run.created_at), finished = epoch(run.finished_at);
    const start = first && created ? Math.min(first, created) : first || created;
    const end = active ? 0 : Math.max(start, last, finished);
    if (!created || start < created || (!active && (!finished || last > finished))) partial = true;
    return { start, end, nodes, events, partial };
  }

  // Always work with a prefix count. Two steps can land on the same
  // millisecond and still be visited individually with Previous and Next.
  function countAt(events, at) {
    let lo = 0, hi = events.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (events[mid].at <= at) lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }

  // Snapshots may update after a board request, or repeat on SSE reconnect.
  // Seed each new selection silently. Keep only recent identities, including
  // overwritten phases, and never sonify a backfill from before the baseline.
  function liveFeed() {
    const seen = new Set();
    let selection = '', baseline = 0;
    function reset() {
      seen.clear();
      selection = '';
      baseline = 0;
    }
    function update(id, events) {
      const first = id !== selection;
      if (first) {
        reset();
        selection = id;
        baseline = events[events.length - 1]?.at || 0;
      }
      const fresh = [];
      for (const e of events) {
        if (!first && e.at >= baseline && !seen.has(e.key)) fresh.push(e);
        seen.add(e.key);
      }
      // Retain the current snapshot plus a bounded history of dropped keys.
      if (seen.size > events.length + 4096) {
        seen.clear();
        for (const e of events) seen.add(e.key);
      }
      return fresh;
    }
    return { reset, update };
  }

  N.playbackTimeline = { pipeline, countAt, liveFeed };
})(window);
