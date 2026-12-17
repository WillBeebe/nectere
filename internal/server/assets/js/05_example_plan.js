(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const { qs, taskBucket, formatStatusLabel, resolveModelBadge } = N.fmt;
  const graphId = 'example:invoice-dates';
  let graph, surface, observer, unsubscribe;
  let visible = false;
  let selectedKey = 'example:formatter';

  // Local to this preview. No swarm selection, conversation IDs or live task actions.
  function step(id, title, status, agent, model, durationLabel, message) {
    const modelBadge = resolveModelBadge(model, []);
    const subtitle = `${formatStatusLabel(status)} · @${agent}`;
    return {
      key: `example:${id}`, id, kind: 'task', shape: 'rect', dense: true,
      title, subtitle, status, bucket: taskBucket({ status }), durationLabel,
      modelBadge, modelTag: modelBadge.text, speaker: `${model} · @${agent}`, message,
      tooltip: `${title} — ${subtitle} · ${model}\n${message}`,
    };
  }

  function showMessage(node) {
    selectedKey = node.key;
    // Keep resize and theme changes quiet for readers of the live region.
    const speaker = qs('example-speaker');
    const message = qs('example-message');
    if (speaker.textContent !== node.speaker) speaker.textContent = node.speaker;
    if (message.textContent !== node.message) message.textContent = node.message;
  }

  function render() {
    if (!visible || !graph || !surface) return;
    const { width, height } = surface.getBoundingClientRect();
    if (!width || !height) return;
    const metrics = N.graph.optionCScaleMetrics(width, height);
    // Keep the same four steps on every device. The controller routes
    // dependencies around wrapped siblings on narrow screens.
    const room = width - (width >= 500 ? 20 : 0) - 32;
    const horizontal = room >= 3 * metrics.denseLrMin + 2 * metrics.lrGapX
      && (width >= 1.8 * height || N.ui?.getGraphOrientation?.() === 'LR');
    const start = step('formats', 'Map date formats', 'accepted', 'scout', 'Gemini Flash', '18s',
      'I found two copies of the date formatter and saved an invoice and its CSV export for comparison.');
    const work = step('formatter', 'Reuse formatter', 'active', 'worker', 'Claude Opus', '32s',
      'I’m switching CSV exports to the invoice formatter. I’ll keep the customer’s time zone and date format.');
    const tests = step('midnight', 'Test midnight', 'active', 'tester', 'Claude Sonnet', '24s',
      'I’m checking one second before and after local midnight in every supported time zone.');
    const finish = step('verify', 'Compare dates', 'waiting_deps', 'verifier', 'Gemini Pro', '',
      'When both steps finish, I’ll compare the invoice and CSV dates with the originals and review the midnight tests.');
    const middle = [work, tests];
    const nodes = [start, ...middle, finish];
    const edge = (from, to) => ({ key: `${from}->${to}`, from, to, kind: 'handoff' });
    const edges = middle.flatMap(({ key }) => [edge(start.key, key), edge(key, finish.key)]);
    const selected = nodes.find((node) => node.key === selectedKey) || finish;
    graph.update({
      graphId, nodes, edges, selectedKey: selected.key, orientation: horizontal ? 'LR' : 'TD',
    }, { immediate: true });
    showMessage(selected);
  }

  function show(next) {
    if (visible === Boolean(next)) return;
    if (!next) {
      visible = false;
      observer?.disconnect?.();
      observer = null;
      root.removeEventListener?.('resize', render);
      unsubscribe?.();
      unsubscribe = null;
      // Tear down the preview controller and its WebGL backdrop when hidden.
      if (graph) {
        if (typeof graph.destroy === 'function') {
          graph.destroy();
        } else {
          graph.update?.({ graphId, nodes: [], edges: [] }, { immediate: true });
        }
        graph = null;
      }
      surface = null;
      return;
    }
    if (!graph) {
      const viewport = qs('example-graph-box');
      const svg = qs('example-graph');
      if (!viewport?.parentElement || !svg || !qs('example-speaker') || !qs('example-message')) return;
      surface = viewport.parentElement;
      graph = N.graph.createGraphController({
        svg, viewport, emptyEl: qs('example-graph-empty'), prefix: 'example',
        onSelect(node) {
          if (!graph) return;
          graph.setSelectedKey(node.key);
          showMessage(node);
        },
      });
      if (root.ResizeObserver) observer = new root.ResizeObserver(render);
    }
    visible = true;
    if (observer) observer.observe(surface);
    else root.addEventListener?.('resize', render);
    unsubscribe = N.store?.subscribe?.(({ prefs }) => [
      prefs.uiScale, prefs.modelIconPack, prefs.graphOrientation, prefs.progressStyle,
    ], render);
    render();
  }

  N.examplePlan = { show };
})(window);
