(function (root) {
  'use strict';
  const N = (root.__nectere = root.__nectere || {});
  const labels = {
    swarm_stalled: 'Stall reported', swarm_stalled_recovered: 'Wake requested',
    swarm_cancelled: 'Swarm cancelled', swarm_completed: 'Swarm completed', swarm_pruned: 'Swarm pruned',
    task_claimed: 'Task claimed', work_reported: 'Work reported',
    witness_reviewed: 'Review recorded', task_finalized: 'Task finalized',
  };
  const progress = new Set(['task_claimed', 'work_reported', 'witness_reviewed', 'task_finalized']);
  function elapsed(ms) {
    if (!Number.isFinite(ms) || ms < 0) return 'unknown';
    if (ms < 1000) return ms + ' ms';
    if (ms < 60000) return (ms / 1000).toFixed(1) + ' s';
    return Math.floor(ms / 60000) + 'm ' + Math.floor(ms / 1000 % 60) + 's';
  }

  // A wake is an attempt. Only label subsequent, observed work as progress.
  // The watchdog is swarm-wide, so never infer a causal link to a single task.
  function recovery(events) {
    const points = [];
    let pending = 0;
    for (const e of events) {
      if (!Object.hasOwn(labels, e.action) || !Number.isFinite(e.at) || e.at <= 0) continue;
      const isProgress = progress.has(e.action);
      if (isProgress && !pending) continue;
      const stall = e.action === 'swarm_stalled' || e.action === 'swarm_stalled_recovered';
      if (!pending && !stall) continue;
      let label = labels[e.action];
      if (stall) {
        if (!pending || e.action === 'swarm_stalled_recovered') pending = e.at;
      } else {
        if (isProgress) label += ' · ' + (e.task || 'run') + ' · ' + elapsed(e.at - pending) + ' later';
        pending = 0;
      }
      points.push({ key: 'board-' + e.seq, at: e.at, label });
    }
    return { points, pending: !!pending };
  }

  function derive(data) {
    const { points, pending } = recovery(data.events);
    const routes = data.routes.slice().reverse().filter(r => r.at > 0).map(r => ({
      at: r.at, task: r.task, label: [
        r.role, r.requested && r.requested !== r.model ? r.requested + ' → ' + r.model : r.model,
        r.reason?.replaceAll('_', ' '), r.task,
      ].filter(Boolean).join(' · ') || 'Model selected',
    }));
    const trials = data.trials.slice().sort((a,b) => Number(a.accepted) - Number(b.accepted) || b.duration - a.duration);
    const starts = trials.filter(t => t.started > 0).map(trialStart);
    return { points, routes, trials, starts, pending, partial: !!data.partial };
  }

  function trialStart(t) {
    return {at:t.started, task:t.task, label:[t.task, t.experiment, t.arm, 'Trial started'].filter(Boolean).join(' · ')};
  }

  function extend(score, record) {
    const nodes = score.nodes.slice(), events = score.events.slice();
    for (const [name, list] of [['Recovery',record.points],['Routing',record.routes],['Trials',record.starts]]) {
      if (!list.length) continue;
      // Use a distinct key even for tasks literally named "Recovery".
      const id = Symbol(name);
      nodes.push({ id, name, kind: 'diagnostic' });
      list.forEach((item,i) => events.push({ ...item, id, key: name + i, kind:'diagnostic' }));
    }
    events.sort((a,b) => a.at - b.at);
    const start = Math.min(score.start || Infinity, events[0]?.at || Infinity);
    return { ...score, nodes, events, partial: score.partial || record.partial, start: Number.isFinite(start) ? start : 0 };
  }

  function make(tag, cls, text) {
    const n = document.createElement(tag);
    n.className = cls;
    if (text != null) n.textContent = text;
    return n;
  }

  function render(host, data, seek) {
    const record = derive(data);
    const { points, routes, trials, pending } = record;
    const head = make('div','flight-head');
    const tail = make('div','flight-log');
    const trialSelect = make('select','flight-trial');
    trialSelect.setAttribute('aria-label','Experiment trial, unsuccessful and slowest first');
    const metrics = make('div','flight-metrics');
    const status = make('p','muted-text');
    const addButton = (parent, name, item) => {
      const btn = make('button','btn-ghost btn-sm',name);
      btn.type = 'button';
      btn.onclick = () => seek(item);
      parent.append(btn);
    };
    head.append(make('strong','',points.filter(p => p.label === labels.swarm_stalled).length + ' stall reminders · '
      + routes.length + ' routing decisions · ' + trials.length + ' trials'));
    if (points.length) addButton(head,'First recovery event',points[0]);
    status.textContent = [data.partial && 'Partial history. Earlier events or measurements may be missing.',
      pending && 'No subsequent progress recorded.',
      !trials.length && 'No experiment trials recorded.',
      'Recovery is shown for the whole swarm.'].filter(Boolean).join(' ');
    trials.forEach((t,i) => {
      const option = make('option','',t.task + ' · ' + t.experiment + ' · ' + t.arm
        + (t.accepted ? '' : ' · not accepted') + ' · ' + elapsed(t.duration));
      option.value = String(i);
      trialSelect.append(option);
    });
    function select() {
      const t = trials[Number(trialSelect.value) || 0];
      metrics.replaceChildren();
      tail.replaceChildren();
      if (t) {
        const metric = (title,value) => {
          const cell = make('div','');
          cell.append(make('span','',title),make('strong','tnum',value));
          metrics.append(cell);
        };
        metric('Worker model',t.model || 'Unknown');
        metric('Quota at claim', t.quota >= 0 ? t.quota.toFixed(1)+'%' : 'Unknown');
        metric('Worker WTU',t.usage_known ? t.worker.toLocaleString() : 'Unknown');
        metric('Verifier WTU',t.usage_known ? t.verifier.toLocaleString() : 'Unknown');
        metric('Recorded cost',t.cost_known ? '$' + t.cost_usd.toFixed(4) : 'Unknown');
        metric('Bucket 429s',t.rate_limits ?? 'Unknown');
        metric('Treatment share',t.pct >= 0 ? t.pct+'%' : 'Unknown');
        metric('Dissents / reworks', t.dissents+' / '+t.reworks);
        const detail = make('div','flight-links');
        if (t.started > 0) addButton(detail,'Trial start',trialStart(t));
        const stall = t.started > 0 && t.finished >= t.started && points.find(p =>
          p.label === labels.swarm_stalled && p.at >= t.started && p.at <= t.finished);
        if (stall) addButton(detail,'First stall during trial',stall);
        if (t.schedule) detail.append(make('span','muted-text','Schedule ' + t.schedule.slice(0,12)));
        if (t.stage > 0) detail.append(make('span','muted-text','Stage began ' + new Date(t.stage).toLocaleString()));
        metrics.append(detail);
      }
      const items = points.concat(routes.filter(r => !t || !r.task || r.task === t.task)).sort((a,b) => a.at - b.at);
      for (const e of items) addButton(tail, new Date(e.at).toLocaleTimeString() + ' · ' + e.label, e);
      tail.hidden = items.length === 0;
    }
    trialSelect.hidden = !trials.length;
    trialSelect.onchange = select;
    select();
    host.replaceChildren(head,trialSelect,metrics,tail,status);
    N.picker?.scan?.(host);
    return record;
  }

  // No background telemetry polling. Expand to freeze replay and read one
  // local snapshot. Closing, switching or following live drops stale replies.
  let request;
  function reset(sw, stop, onData, seek) {
    request?.abort();
    request = null;
    const panel = document.getElementById('replay-flight');
    if (!panel) return;
    const body = document.getElementById('flight-body');
    panel.ontoggle = null;
    panel.open = false;
    panel.hidden = !sw || !!sw.is_remote;
    body.replaceChildren();
    if (panel.hidden) return;
    panel.ontoggle = async () => {
      if (!panel.open) { request?.abort(); request = null; return; }
      stop();
      request?.abort();
      const token = request = new AbortController();
      body.textContent = 'Loading local history…';
      try {
        const data = await N.api.fetch('/api/swarms/' + encodeURIComponent(sw.swarm_id) + '/flight-recorder', {signal:token.signal});
        if (token !== request || !panel.open) return;
        if (data.swarm_id !== sw.swarm_id) throw Error('Source changed');
        if (data.board_seq !== sw.board_seq) data.partial = true;
        onData(render(body, data, seek));
      } catch (err) {
        if (token === request && err.name !== 'AbortError') body.textContent = 'Diagnostics unavailable. Reopen to retry.';
      }
    };
  }

  N.flightRecorder = { reset, derive, extend, render };
})(window);
