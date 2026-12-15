(function (root) {
  const N = root.__nectere;
  const C = N._swarmInternals;
  const { qs, esc } = N.fmt;
  const show = (el, yes) => el?.classList.toggle('hidden', !yes);
  const readable = key => String(key || 'unknown').replace(/_/g, ' ');
  const line = (key, value) => `<div class="work-row"><span>${esc(key)}</span><strong>${esc(value)}</strong></div>`;
  const btn = (label, action) => `<button type="button" class="btn-secondary btn-sm" data-work="${action}">${esc(label)}</button>`;
  const expanded = new Set();
  let current = '', sequence = 0, lastToken = '', opened = false;

  function attach(data) {
    if (data?.swarm && data.outcome?.version === 1) {
      data.swarm = { ...data.swarm, outcome: data.outcome, routing: data.routing || null };
    }
  }

  function handoff(sw, id) {
    if (!id || current !== sw.swarm_id) return;
    C.handoff(`/nectere Consider the profile ${JSON.stringify(id)} for the relevant step in swarm ${sw.swarm_id}. Verify availability, scope and reviewer independence. Keep required approvals and permissions.`,
      sw.coordinator_conversation_id || N.api.currentConvId(), 'Review specialist choice');
  }

  function renderProfiles(panel, profiles, sw) {
    const inputs = panel.querySelector('[data-filter]');
    const list = panel.querySelector('[data-profiles]');
    function filter() {
      const term = inputs.value.trim().toLowerCase();
      const matches = profiles.filter(p => !term ||
        [p.id, p.label, p.role, p.purpose, ...(p.signals || [])].join(' ').toLowerCase().includes(term));
      list.innerHTML = `<small>${matches.length} of ${profiles.length} profiles</small>` + matches.map(p =>
        `<details class="work-profile"><summary>${esc(p.label || p.id)}
          <small>${esc(p.role)} · ${esc(p.available ? p.status : 'unavailable')}</small></summary>
          <code>${esc(p.id)}</code><p>${esc(p.purpose)}</p><p>${esc(p.limits)}</p>
          <small>${esc(p.signed_extension ? 'Signed extension' : 'Host profile')} · ${esc(p.source_version || 'Version unavailable')}</small>
          ${p.manual_reason ? `<small>${esc(p.manual_reason)}</small>` : ''}
          ${p.available && p.trusted ? `<button type="button" class="btn-secondary btn-sm" data-profile="${esc(p.id)}">Discuss in chat</button>` : '<small>Check the installed profile and host policy.</small>'}
        </details>`).join('');
    }
    inputs.oninput = filter;
    list.onclick = e => handoff(sw, e.target.closest('[data-profile]')?.dataset.profile);
    filter();
  }

  async function inspect(sw) {
    const panel = qs('sw-outcome-routing');
    const seq = ++sequence;
    const url = `/api/swarms/${encodeURIComponent(sw.swarm_id)}/routing`;
    panel.innerHTML = '<p>Checking the local catalog…</p>';
    const [data, inventory] = await Promise.allSettled([N.api.fetch(url), N.api.fetch('/api/agents/inventory')]);
    if (!opened || seq !== sequence || current !== sw.swarm_id) return;
    const view = data.value?.routing;
    const rows = view?.decisions || [];
    const obs = view?.observations || [];
    const profiles = inventory.value?.profiles;
    const memberRows = Object.values(sw.members || {}).filter(m => m && m.role !== 'coordinator');
    panel.innerHTML = memberRows.map(m => line(m.agent || m.role, m.model_label || m.model_enum || m.state)).join('') +
      (view ? `<h3>Profile selection · ${esc(readable(view.mode))}</h3>` : '<p>Routing observations unavailable.</p>') +
      rows.map(d => `<details class="work-profile"><summary>${esc(d.task)} · ${d.considered} checked</summary>
        <p>${esc(d.declined ? 'Suggestion declined for these inputs.' : d.reason)}</p>
        ${line('Matched profiles', (d.eligible || []).join(', ') || 'None')}
        ${Object.entries(d.exclusions || {}).map(([code,n]) => line(readable(code), String(n))).join('')}</details>`).join('') +
      (obs.length ? `<details class="work-profile"><summary>Recent decisions · ${obs.length}</summary>
        ${obs.map(r => line(`${r.considered} checked · ${r.state}`, r.selected || r.recommendation || readable(r.reason))).join('')}
        <small>Local observations expire after seven days. A recommendation does not confirm a start.</small></details>` : '') +
      (view?.dropped ? `<small>${view.dropped} observations dropped or evicted</small>` : '') +
      (Array.isArray(profiles) ? '<label class="work-search">Find a profile<input type="search" data-filter placeholder="Search by capability, role or ID"></label><div data-profiles></div>'
        : '<p>No installed inventory was returned. Check the host plugin version.</p>');
    if (Array.isArray(profiles)) renderProfiles(panel, profiles, sw);
  }

  function evidenceRow(e) {
    const info = [readable(e.kind), e.scope].filter(Boolean).join(' · ');
    const value = readable(e.state) + (Number.isInteger(e.exit_code) ? ` · exit ${e.exit_code}` : '');
    const refs = [['Reference',e.ref],['Input',e.tree_ref],['Command',e.command_ref],['Output',e.output_ref]];
    return line(info, value) + refs.filter(([,v]) => v).map(([k,v]) => `<code>${k} · ${esc(v)}</code>`).join('');
  }

  async function inspectPatch(sw, o, patch, target, panel) {
    const sub = o.subject;
    const offset = Number(target.dataset.offset || 0);
    const query = new URLSearchParams({task:sub.task, generation:sub.generation, report_ref:sub.report_ref, ref:patch.ref, offset});
    target.disabled = true;
    try {
      const page = await N.api.fetch(`/api/swarms/${encodeURIComponent(sw.swarm_id)}/outcome/patch?${query}`);
      if (!target.isConnected || current !== sw.swarm_id) return;
      if (page.task !== sub.task || page.generation !== sub.generation || page.ref !== patch.ref ||
          page.report_ref !== sub.report_ref || page.offset !== offset || typeof page.content !== 'string') throw Error('Stale');
      panel.hidden = false;
      panel.textContent = page.content;
      panel.scrollTop = 0;
      if (Number.isSafeInteger(page.next_offset) && page.next_offset > offset) {
        target.dataset.offset = page.next_offset;
        target.textContent = 'Next part';
      } else {
        target.dataset.offset = 0;
        target.textContent = 'Read from start';
      }
      panel.focus();
    } catch (_) {
      panel.hidden = false;
      panel.textContent = 'This submitted patch is unavailable. Check the current report and permissions.';
      target.dataset.offset = 0;
      target.textContent = 'Retry';
    } finally { target.disabled = false; }
  }

  function draw(sw, o, body) {
    const patch = o.subject?.report_ref && o.actions?.includes('inspect_changes') &&
      o.evidence?.some(e => e.kind === 'task_handoff' && e.state === 'verified') &&
      o.evidence.find(e => (e.kind === 'patch' || e.kind === 'diff') && e.ref);
    const task = o.subject?.task;
    const decision = sw.routing?.decisions?.[0];
    const prior = body.dataset.swarm === sw.swarm_id && body.querySelector('details')?.open;
    body.dataset.swarm = sw.swarm_id;
    const focus = body.contains(document.activeElement) && document.activeElement?.dataset?.work;
    const label = o.attention_count ? 'Needs your input' :
      o.delivery === 'partial' ? 'Partial delivery' :
      o.work === o.acceptance ? 'Work summary' : readable(o.work);
    body.innerHTML = `<div class="work-label">${esc(label)}</div>
      <h2>${esc(o.summary)}</h2>
      ${o.subject?.description ? `<p>${esc(o.subject.description)}</p>` : ''}
      ${o.attention_count ? btn(`Review pending decisions (${o.attention_count})`, 'attention') : ''}
      ${line('Acceptance', readable(o.acceptance))}${line('Verification', readable(o.verification))}
      ${o.delivery ? line('Delivery', readable(o.delivery)) : ''}
      ${(o.deliveries || []).map(d => line(d.target + (d.required == null ? '' : d.required ? ' · required' : ' · optional'), readable(d.state)) +
        (d.observed_at && d.state === 'observed' ? `<small>${esc(d.observed_at)} · ${d.expected_input_ref ? 'Matched planned input' : 'Destination activity only'}</small>` : '')).join('')}
      ${o.evidence?.length ? `<details class="work-profile" ${prior ? 'open' : ''}><summary>Evidence for this result</summary>
        ${o.evidence.map(evidenceRow).join('')}
        ${patch ? '<pre hidden tabindex="0" aria-label="Submitted patch" data-patch></pre>' + btn('Read submitted patch', 'patch') : ''}
        ${btn('Inspect proofs', 'proofs')}</details>` : ''}
      ${task ? btn(`Inspect ${task}`, 'task') : ''}
      ${decision ? `<div class="work-advice"><strong>${esc(decision.suggested_id || 'Profile unavailable')}</strong>
        <p>${esc(decision.task)} · ${esc(decision.reason)}</p>${decision.suggested_id && !sw.tasks?.[decision.task]?.required_agent
          ? btn('Discuss in chat', 'suggest') + btn('Keep current team', 'decline') : ''}</div>` : ''}`;
    if (focus) Array.from(body.querySelectorAll('[data-work]')).find(b => b.dataset.work === focus)?.focus();
    body.onclick = async e => {
      const target = e.target.closest('[data-work]');
      if (!target || sw.swarm_id !== current) return;
      switch (target.dataset.work) {
        case 'patch': await inspectPatch(sw, o, patch, target, body.querySelector('[data-patch]')); break;
        case 'proofs': qs('subtab-btn-proofs')?.click(); break;
        case 'attention': {
          const region = qs('swarm-blockers');
          region?.scrollIntoView({block:'nearest'});
          region?.querySelector('input, button')?.focus();
          break;
        }
        case 'task':
          expanded.add(current);
          C.renderSwarmOverview(true);
          C.selectAndFocusSwarmTask(sw, task);
          break;
        case 'suggest': handoff(sw, decision.suggested_id); break;
        case 'decline': {
          target.disabled = true;
          try {
            await N.api.fetch(`/api/swarms/${encodeURIComponent(current)}/routing/decline`, {
              method:'POST', body:JSON.stringify({id:decision.id})
            });
          } catch (_) { N.ui?.showToast?.('The recommendation could not be dismissed. Refreshing.', {variant:'warn'}); }
          finally { target.disabled = false; C.refreshSwarmView({abortInFlight:true}); }
        }
      }
    };
  }

  function render(sw, v, scope) {
    const host = qs('sw-outcome'), split = qs('sw-workspace-split');
    if (!host || !split) return false;
    const o = sw?.outcome;
    const id = sw?.swarm_id || '';
    if (current !== id) {
      current = id; lastToken = ''; opened = false; sequence++;
      qs('sw-outcome-routing').textContent = '';
    }
    const enabled = o?.version === 1 && scope !== 'workspace' && !v.pendingDeepLinkTask;
    show(host, enabled);
    if (!enabled) {show(split,true); return false;}
    if (v.selectedSwarmItem || v.overviewMode === 'list') expanded.add(id);
    const open = expanded.has(id);
    const toggle = qs('sw-outcome-toggle'), why = qs('sw-outcome-team');
    const stamp = JSON.stringify([o.view_token || o, sw.routing?.decisions?.[0]?.id]);
    if (stamp !== lastToken) {
      draw(sw, o, qs('sw-outcome-body'));
      lastToken = stamp;
    }
    host.classList.toggle('compact-work',open);
    show(split,open);
    show(qs('sw-outcome-routing'),opened);
    why.setAttribute('aria-expanded', String(opened));
    why.onclick = () => {
      opened = !opened;
      why.setAttribute('aria-expanded', String(opened));
      show(qs('sw-outcome-routing'), opened);
      if (opened) inspect(sw);
    };
    toggle.textContent = open ? 'Back to result' : 'Task graph';
    toggle.setAttribute('aria-expanded',String(open));
    toggle.onclick = () => {
      if (open) {
        expanded.delete(id);
        if (C.hasStore()) {
          C.dispatch(N.actions.itemSelected(null));
          C.dispatch(N.actions.uiUpdated({overviewMode:'graph'}));
        } else { C.S.selectedSwarmItem = null; C.S.overviewMode = 'graph'; }
      } else expanded.add(id);
      opened = false;
      C.renderSwarmOverview(true);
    };
    return !open;
  }
  N.outcome = {attach,render};
})(typeof window !== 'undefined' ? window : globalThis);
