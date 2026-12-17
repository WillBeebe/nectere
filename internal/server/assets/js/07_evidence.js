(function (root) {
  'use strict';
  const N = (root.__nectere = root.__nectere || {});
  const widgets = new WeakMap();
  const digest = s => typeof s === 'string' && /^[0-9a-f]{64}$/.test(s);
  const format = type => 'nectere/' + type + '-checkpoint/v1';
  const maxBytes = 16 * 1024 * 1024;

  // The daemon verifies the full chain. Only export a local comparison
  // receipt. In particular, recording frames may contain config source,
  // tokens, private instructions and task state.
  function receipt(view) {
    const { id, type, checkpoints, root } = view;
    if (view.verified !== true || view.invalid_at || !['pipeline', 'recording'].includes(type) ||
        typeof id !== 'string' || !id || !Array.isArray(checkpoints) || !checkpoints.length ||
        !digest(root) || root !== checkpoints[checkpoints.length - 1]?.hash) return null;
    const out = { format: format(type), id, root, checkpoints: [] };
    for (const c of checkpoints) {
      const seq = out.checkpoints.length + 1;
      // Very long pipeline runs retain a contiguous prefix and a folded tip.
      const folded = type === 'pipeline' && seq === checkpoints.length && digest(c?.folded);
      if (!Number.isSafeInteger(c?.sequence) || (folded ? c.sequence <= seq : c.sequence !== seq) ||
          !digest(c.hash) || !Number.isSafeInteger(c.at)) return null;
      const item = { sequence: c.sequence, at: c.at, hash: c.hash };
      if (typeof c.build === 'string' && /^[a-zA-Z0-9.+_-]{1,96}$/.test(c.build)) item.build = c.build;
      const config = digest(c.policy) ? c.policy : c.config;
      if (digest(config)) item.config = config;
      out.checkpoints.push(item);
    }
    return out;
  }

  function compare(now, saved) {
    if (saved?.format !== now.format || saved.id !== now.id) return 'Choose a checkpoint file for this run.';
    const a = now.checkpoints, b = saved.checkpoints;
    if (!Array.isArray(b) || !b.length || !digest(saved.root) || saved.root !== b[b.length - 1]?.hash)
      return 'The checkpoint file is incomplete or damaged.';
    for (let i = 0; i < b.length; i++) {
      const x = a[i], y = b[i];
      const folded = now.format === format('pipeline') && i === b.length - 1 && i > 0 && y?.sequence > i + 1;
      if (!Number.isSafeInteger(y?.sequence) || (!folded && y.sequence !== i + 1) || !digest(y.hash) || !Number.isSafeInteger(y.at))
        return 'Invalid saved checkpoint #' + (i + 1) + '.';
      if (!x || x.sequence < y.sequence) return 'Only the first ' + i + ' match. Current history ends before saved checkpoint #' + y.sequence + '.';
      if (x.sequence > y.sequence) return 'The first ' + i + ' match. Checkpoint #' + y.sequence + ' is no longer retained.';
      if (x.hash !== y.hash || x.at !== y.at || x.config !== y.config || x.build !== y.build) {
        const field = x.config !== y.config ? 'configuration' : x.build !== y.build ? 'build' :
          x.at !== y.at ? 'time' : 'hash';
        return 'First difference at #' + x.sequence + ' (' + field + '). ' + i + ' earlier checkpoints match.';
      }
    }
    return a.length === b.length ? 'All ' + b.length + ' checkpoints match.'
      : 'Matches through #' + b.length + '. Current history has ' + (a.length - b.length) + ' more.';
  }

  function showCheckpoint(w) {
    const i = Number(w.range.value);
    const c = w.data.checkpoints[i];
    const config = c.config || w.config;
    w.meta.textContent = ['#' + c.sequence, new Date(c.at).toLocaleString(), w.changes[i],
      (c.build || w.build) && 'Build ' + (c.build || w.build), config && 'Config ' + config.slice(0, 12)]
      .filter(Boolean).join(' · ');
    w.meta.title = [c.hash, config].filter(Boolean).join('\n');
    w.range.setAttribute('aria-valuetext', w.meta.textContent);
  }

  function create(container) {
    const make = (tag, cls, text) => {
      const el = document.createElement(tag);
      el.className = cls;
      if (text) el.textContent = text;
      return el;
    };
    const details = make('details', 'run-evidence');
    const summary = make('summary', '');
    const range = make('input', 'evidence-range');
    range.type = 'range';
    range.min = 0;
    range.setAttribute('aria-label', 'Inspect pipeline checkpoint');
    const meta = make('p', 'evidence-meta muted-text');
    const actions = make('div', 'evidence-actions');
    const save = make('button', 'btn-ghost btn-sm', 'Save checkpoint');
    const compareFile = make('button', 'btn-ghost btn-sm', 'Compare file');
    const picker = make('input', '');
    const result = make('p', 'evidence-result');
    result.setAttribute('role', 'status');
    save.type = compareFile.type = 'button';
    picker.type = 'file';
    picker.accept = '.json';
    picker.hidden = true;
    compareFile.onclick = () => picker.click();
    actions.append(save, compareFile, picker);
    details.append(summary, range, meta, actions, result);
    container.replaceChildren(details);
    const widget = { summary, range, meta, result };
    range.oninput = () => showCheckpoint(widget);
    save.onclick = () => {
      const data = widget.data;
      try {
        const blob = new Blob([JSON.stringify(data)], { type: 'application/json' });
        if (blob.size > maxBytes) throw new Error();
        const link = document.createElement('a');
        link.download = 'nectere-checkpoint-' + data.root.slice(0, 12) + '.json';
        link.href = URL.createObjectURL(blob);
        try { link.click(); }
        finally { setTimeout(() => URL.revokeObjectURL(link.href), 1000); }
        result.textContent = 'Keep the file separately to detect later changes or missing history.';
      } catch (_) { result.textContent = 'Could not save the checkpoint file.'; }
    };
    picker.onchange = async () => {
      const file = picker.files?.[0];
      picker.value = '';
      if (!file) return;
      try {
        if (file.size > maxBytes) throw new Error();
        const saved = JSON.parse(await file.text());
        result.textContent = compare(widget.data, saved);
      } catch (_) { result.textContent = 'Choose a valid Nectere checkpoint JSON file up to 16 MiB.'; }
    };
    widgets.set(container, widget);
    return widget;
  }

  function render(container, view) {
    if (!container) return;
    const data = view && receipt(view);
    if (!data) {
      widgets.delete(container);
      container.replaceChildren();
      if (view) {
        const warn = document.createElement('span');
        warn.setAttribute('role', 'alert');
        warn.textContent = 'Checkpoint verification failed' +
          (view.invalid_at ? ' at #' + view.invalid_at : '') + '.';
        container.append(warn);
      }
      return;
    }
    let w = widgets.get(container);
    if (!w || w.data.id !== data.id || w.data.format !== data.format) w = create(container);
    if (w.data?.root !== data.root) w.result.textContent = '';
    const follow = !w.data || Number(w.range.value) === w.data.checkpoints.length - 1;
    w.data = data;
    const list = data.checkpoints;
    w.summary.textContent = (view.partial ? 'Partial history · ' : '') +
      list.length + ' verified ' + (list.length === 1 ? 'checkpoint' : 'checkpoints') + ' · ' + data.root.slice(0, 12);
    w.summary.title = data.root;
    w.build = w.config = '';
    for (const c of list) {
      if (c.build) w.build = c.build;
      if (c.config) w.config = c.config;
    }
    w.changes = view.type !== 'pipeline' ? [] : view.checkpoints.map(c => {
      const names = (c.changed || []).slice(0, 3).map((id, i) => [id, c.updates?.[i]?.status].filter(Boolean).join(' '));
      const extra = (c.changed?.length || 0) + (c.more || 0) - names.length;
      if (extra > 0) names.push('+' + extra);
      return names.join(', ') || c.status;
    });
    w.range.hidden = view.type !== 'pipeline' || list.length < 2;
    w.range.max = list.length - 1;
    if (follow || w.range.hidden || Number(w.range.value) >= list.length) w.range.value = list.length - 1;
    showCheckpoint(w);
  }

  N.evidence = { render };
})(window);
