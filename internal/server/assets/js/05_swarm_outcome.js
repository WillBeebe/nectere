(function (root) {
  const N = root.__nectere;
  const C = N._swarmInternals;
  const { qs, esc } = N.fmt;
  const show = (el, yes) => el?.classList.toggle('hidden', !yes);
  const readable = key => String(key || 'unknown').replace(/_/g, ' ');
  const line = (key, value) => `<div class="work-row"><span>${esc(key)}</span><strong>${esc(value)}</strong></div>`;
  const btn = (label, action) => `<button type="button" class="btn-secondary btn-sm" data-work="${action}">${esc(label)}</button>`;
  // Count only decisions a person can act on (permissions and questions);
  // autonomous notices such as deadlocked accords stay with the coordinator.
  const actionableKind = (kind) => {
    const k = String(kind || '').trim().toLowerCase();
    return k !== 'question_answered' && (k === 'pending_permission' || k.includes('question'));
  };
  const actionableCount = (o) => (Array.isArray(o?.attention) ? o.attention.filter((a) => actionableKind(a?.kind)).length : 0);
  const displaySummary = (o) => {
    const s = String(o?.summary || '');
    if (!s.startsWith('Needs attention · ') || actionableCount(o)) return s;
    return o.work === 'completed' ? 'Work completed.' : `Work ${readable(o.work)}.`;
  };
  const OUTCOME_LIST_CAP = 50;
  let current = '', sequence = 0, lastToken = '', opened = false;
  let delivLimit = OUTCOME_LIST_CAP, evidLimit = OUTCOME_LIST_CAP;
  let boundCloseHost = null;

  function outcomeStamp(sw, o) {
    if (!o) return '';
    const decId = sw?.routing?.decisions?.[0]?.id || '';
    if (o.view_token) return `t:${o.view_token}|${decId}`;
    return [
      sw?.swarm_id || '', sw?.board_seq || 0, sw?.updated_at || '',
      o.work || '', o.verification || '', o.acceptance || '', o.delivery || '',
      o.summary || '', o.subject?.task || '', o.subject?.generation || 0, o.subject?.report_ref || '',
      (o.actions || []).join(','), (o.deliveries || []).length, (o.evidence || []).length,
      (o.attention || []).length, decId,
    ].join('|');
  }

  function onOutcomeClosed() {
    lastToken = '';
    opened = false;
    sequence++;
    delivLimit = OUTCOME_LIST_CAP;
    evidLimit = OUTCOME_LIST_CAP;
    const body = qs('sw-outcome-body');
    if (body) {
      C?.domKeyCache?.delete?.(body);
      body.innerHTML = '';
      body.onclick = null;
    }
    const routing = qs('sw-outcome-routing');
    if (routing) {
      C?.domKeyCache?.delete?.(routing);
      routing.innerHTML = '';
      routing.onclick = null;
      show(routing, false);
    }
    qs('sw-outcome-team')?.setAttribute?.('aria-expanded', 'false');
  }

  function attach(data) {
    if (data?.swarm && data.outcome?.version === 1) {
      data.swarm = { ...data.swarm, outcome: data.outcome, routing: data.routing || null };
    }
  }

  function handoff(sw, id) {
    if (C.isRemoteSwarm?.(sw)) return;
    if (!id || current !== sw.swarm_id) return;
    C.handoff(`/nectere Consider the profile ${JSON.stringify(id)} for the relevant step in swarm ${sw.swarm_id}. Verify availability, scope and reviewer independence. Keep required approvals and permissions.`,
      sw.coordinator_conversation_id || N.api.currentConvId(), 'Review specialist choice');
  }

  function renderProfiles(panel, profiles, onSelect, actionLabel) {
    const inputs = panel.querySelector('[data-filter]');
    const list = panel.querySelector('[data-profiles]');
    let limit = OUTCOME_LIST_CAP;
    let lastTerm = '';
    function filter() {
      const term = inputs.value.trim().toLowerCase();
      if (term !== lastTerm) {
        lastTerm = term;
        limit = OUTCOME_LIST_CAP;
      }
      const matches = profiles.filter(p => !term ||
        [p.id, p.label, p.role, p.purpose, ...(p.signals || [])].join(' ').toLowerCase().includes(term));
      const shown = matches.slice(0, limit);
      const rem = matches.length - shown.length;
      list.innerHTML = `<small>${matches.length} of ${profiles.length} profiles</small>` + shown.map(p =>
        `<details class="work-profile"><summary>${esc(p.label || p.id)}
          <small>${esc(p.role)} · ${esc(p.available ? p.status : 'unavailable')}</small></summary>
          <code>${esc(p.id)}</code><p>${esc(p.purpose)}</p><p>${esc(p.limits)}</p>
          <small>${esc(p.signed_extension ? 'Signed extension' : 'Host profile')} · ${esc(p.source_version || 'Version unavailable')}</small>
          ${p.manual_reason ? `<small>${esc(p.manual_reason)}</small>` : ''}
          ${p.available && p.trusted ? `<button type="button" class="btn-secondary btn-sm" data-profile="${esc(p.id)}">${esc(actionLabel)}</button>` : '<small>Check the installed profile and host policy.</small>'}
        </details>`).join('') +
        (rem > 0 ? `<button type="button" class="btn-secondary btn-sm" data-profiles-more="1">Show more (${rem} remaining)</button>` : '');
    }
    let filterTimer = null;
    inputs.oninput = () => {
      if (filterTimer) clearTimeout(filterTimer);
      filterTimer = setTimeout(() => {
        filterTimer = null;
        if (panel && panel.isConnected === false) return;
        filter();
      }, 120);
    };
    list.onclick = e => {
      const moreBtn = e.target.closest('[data-profiles-more]');
      if (moreBtn && moreBtn.dataset && 'profilesMore' in moreBtn.dataset) {
        e.stopPropagation?.();
        if (filterTimer) { clearTimeout(filterTimer); filterTimer = null; }
        limit += OUTCOME_LIST_CAP;
        filter();
        return;
      }
      const id = e.target.closest('[data-profile]')?.dataset.profile;
      const p = id && profiles.find(p => p.id === id && p.trusted && p.available);
      if (p) onSelect(p);
    };
    filter();
  }

  // The coordinator deliberately receives an ordinary role-only pair.
  // A catalog choice is a request for consideration, never a tool grant.
  function firstRequest(goal, profile) {
    if (!goal.trim()) return '';
    const lines = [
      '/nectere ' + goal.trim(),
      'Start a local swarm with guided_review=true. Enroll one worker and an independent parked verifier, using the role defaults. Preserve any stronger requirements.',
      'Pin the verifier in witnesses, check the result and show the outcome with evidence. If independent review is unavailable, leave the task open.'
    ];
    if (profile) lines.push(`Consider the profile ${JSON.stringify(profile.id)} for its stated role. Check availability, scope and consent before use. Ask before substituting another profile.`);
    return lines.join('\n');
  }

  function bindStart() {
    const goal = qs('start-goal'), send = qs('btn-empty-start-swarm');
    if (!goal || !send || !goal.tagName || String(goal.tagName).toLowerCase() !== 'textarea') return;
    const preview = qs('start-text'), note = qs('start-note'), example = qs('start-example');
    const selected = qs('start-selection'), chooser = qs('start-profiles'), panel = qs('start-inventory');
    // A connection change must not convert a copy click into a send.
    const mode = () => N.api.isSidecarHosted() ? 'host' :
      (N.store?.getState?.().health?.data?.ls_connected ?? N.state?.health?.ls_connected) === true ? 'start' : 'copy';
    let action = mode();
    let profile = null, busy = false, loaded = false, sent = '';
    function update() {
      const prompt = firstRequest(goal.value, profile);
      preview.textContent = prompt || 'Enter a goal to preview the request.';
      action = mode();
      send.disabled = !prompt || busy || (action !== 'copy' && prompt === sent);
      send.textContent = busy ? 'Preparing…' : {host:'Send to chat',start:'Start plan',copy:'Copy request'}[action];
      note.textContent = sent && sent === prompt ? 'Check your coding chat for the request.' : {
        host:'Your coding host handles the request and any approvals.',
        start:'Starts a new chat and requests a worker and verifier.',
        copy:'Paste the request in your coding chat to begin.',
      }[action];
      example.disabled = !!goal.value.trim() || busy;
      show(selected, !!profile);
      selected.querySelector('span').textContent = profile ? `Consider ${profile.label || profile.id}` : '';
    }
    N.outcome.refreshStart = () => { if (!busy && action !== mode()) update(); };
    goal.oninput = update;
    example.onclick = () => {
      if (goal.value.trim()) return;
      goal.value = goal.dataset?.example || goal.placeholder;
      update();
      goal.focus();
    };
    selected.querySelector('button').onclick = () => {
      profile = null;
      update();
      chooser.querySelector('summary').focus();
    };
    const review = qs('start-preview');
    review.ontoggle = () => { if (review.open) chooser.open = false; };
    chooser.ontoggle = async () => {
      if (chooser.open) review.open = false;
      if (!chooser.open || loaded) return;
      loaded = true;
      panel.textContent = 'Checking installed profiles…';
      try {
        const {profiles} = await N.api.fetch('/api/agents/inventory');
        if (!Array.isArray(profiles)) throw Error('missing inventory');
        panel.innerHTML = '<label>Find a profile<input type="search" data-filter placeholder="Search by task, role or ID"></label><div data-profiles></div>';
        renderProfiles(panel, profiles, p => {
          profile = p;
          chooser.open = false;
          update();
          chooser.querySelector('summary').focus();
        }, 'Consider this profile');
      } catch (_) {
        loaded = false;
        panel.textContent = 'Catalog unavailable. Reopen to retry or continue with the two roles.';
      }
    };
    send.onclick = async () => {
      const prompt = firstRequest(goal.value, profile);
      if (busy || !prompt) return;
      // Host discovery can finish after the view mounts. Never turn a copy
      // action into a send without a second click on the updated label.
      if (action !== mode()) {
        update();
        return;
      }
      if (action !== 'copy' && prompt === sent) return;
      const selectedAction = action;
      busy = true;
      update();
      let manual = false;
      try {
        if (selectedAction === 'start') {
          const created = await N.api.postJson('/_sidecar/new-conversation', {
            message:prompt, title:goal.value.trim().slice(0, 90),
            workspaceUris:N.store?.getState?.().workspace?.uris || N.state?.workspaceUris || [],
          });
          manual = !created?.ok || !created.conversationId;
        } else {
          manual = (await C.handoff(prompt, N.api.currentConvId(), 'Start a reviewed task')) === false;
        }
      } catch (_) { manual = true; }
      finally {
        if (selectedAction !== 'copy') sent = prompt;
        busy = false;
        update();
      }
      if (manual) {
        qs('start-preview').open = true;
        note.textContent = 'Check your chat first. If needed, copy the request from the preview.';
        preview.focus();
      }
    };
    update();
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
    let decLimit = OUTCOME_LIST_CAP, obsLimit = OUTCOME_LIST_CAP;
    function renderRoutingBody() {
      const shownRows = rows.slice(0, decLimit);
      const remRows = rows.length - shownRows.length;
      const shownObs = obs.slice(0, obsLimit);
      const remObs = obs.length - shownObs.length;
      panel.innerHTML = memberRows.map(m => line(m.agent || m.role, m.model_label || m.model_enum || m.state)).join('') +
        (view ? `<h3>Profile selection · ${esc(readable(view.mode))}</h3>` : '<p>Routing observations unavailable.</p>') +
        shownRows.map(d => `<details class="work-profile"><summary>${esc(d.task)} · ${d.considered} checked</summary>
          <p>${esc(d.declined ? 'Suggestion declined for these inputs.' : d.reason)}</p>
          ${line('Matched profiles', (d.eligible || []).join(', ') || 'None')}
          ${Object.entries(d.exclusions || {}).map(([code,n]) => line(readable(code), String(n))).join('')}</details>`).join('') +
        (remRows > 0 ? `<button type="button" class="btn-secondary btn-sm" data-routing-more="decisions">Show more (${remRows} remaining)</button>` : '') +
        (obs.length ? `<details class="work-profile"><summary>Recent decisions · ${obs.length}</summary>
          ${shownObs.map(r => line(`${r.considered} checked · ${r.state}`, r.selected || r.recommendation || readable(r.reason))).join('')}
          ${remObs > 0 ? `<button type="button" class="btn-secondary btn-sm" data-routing-more="observations">Show more (${remObs} remaining)</button>` : ''}
          <small>Local observations expire after seven days. A recommendation does not confirm a start.</small></details>` : '') +
        (view?.dropped ? `<small>${view.dropped} observations dropped or evicted</small>` : '') +
        (Array.isArray(profiles) ? '<label class="work-search">Find a profile<input type="search" data-filter placeholder="Search by capability, role or ID"></label><div data-profiles></div>'
          : '<p>No installed inventory was returned. Check the host plugin version.</p>');
      if (Array.isArray(profiles) && !C.isRemoteSwarm?.(sw)) renderProfiles(panel, profiles, p => handoff(sw, p.id), N.api.isSidecarHosted?.() ? 'Discuss in chat' : 'Copy profile request');
    }
    panel.onclick = e => {
      const more = e.target.closest?.('[data-routing-more]')?.dataset?.routingMore;
      if (more === 'decisions') { e.stopPropagation?.(); decLimit += OUTCOME_LIST_CAP; renderRoutingBody(); }
      else if (more === 'observations') { e.stopPropagation?.(); obsLimit += OUTCOME_LIST_CAP; renderRoutingBody(); }
    };
    renderRoutingBody();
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
    // Built by hand so the dashboard also runs in hosts without URLSearchParams (gjs test harness).
    const query = Object.entries({task:sub.task, generation:sub.generation, report_ref:sub.report_ref, ref:patch.ref, offset})
      .map(([k, v]) => `${encodeURIComponent(k)}=${encodeURIComponent(v ?? '')}`).join('&');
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
    const actionCount = actionableCount(o);
    const label = actionCount ? 'Needs your input' :
      o.delivery === 'partial' ? 'Partial delivery' :
      o.work === o.acceptance ? 'Work summary' : readable(o.work);
    const deliveries = Array.isArray(o.deliveries) ? o.deliveries : [];
    const shownDeliv = deliveries.slice(0, delivLimit);
    const remDeliv = deliveries.length - shownDeliv.length;
    const evidence = Array.isArray(o.evidence) ? o.evidence : [];
    const shownEvid = evidence.slice(0, evidLimit);
    const remEvid = evidence.length - shownEvid.length;
    body.innerHTML = `<div class="work-label">${esc(label)}</div>
      <h2>${esc(displaySummary(o))}</h2>
      ${o.subject?.description ? `<p>${esc(o.subject.description)}</p>` : ''}
      ${actionCount ? btn(`Review pending decisions (${actionCount})`, 'attention') : ''}
      ${line('Acceptance', readable(o.acceptance))}${line('Verification', readable(o.verification))}
      ${o.delivery ? line('Delivery', readable(o.delivery)) : ''}
      ${shownDeliv.map(d => line(d.target + (d.required == null ? '' : d.required ? ' · required' : ' · optional'), readable(d.state)) +
        (d.observed_at && d.state === 'observed' ? `<small>${esc(d.observed_at)} · ${d.expected_input_ref ? 'Matched planned input' : 'Destination activity only'}</small>` : '')).join('')}
      ${remDeliv > 0 ? btn(`Show more (${remDeliv} remaining)`, 'more-deliveries') : ''}
      ${evidence.length ? `<details class="work-profile" ${prior ? 'open' : ''}><summary>Evidence for this result</summary>
        ${shownEvid.map(evidenceRow).join('')}
        ${remEvid > 0 ? btn(`Show more (${remEvid} remaining)`, 'more-evidence') : ''}
        ${patch ? '<pre hidden tabindex="0" aria-label="Submitted patch" data-patch></pre>' + btn('Read submitted patch', 'patch') : ''}
        </details>` : ''}
      ${task ? btn(`Inspect ${task}`, 'task') : ''}
      ${decision ? `<div class="work-advice"><strong>${esc(decision.suggested_id || 'Profile unavailable')}</strong>
        <p>${esc(decision.task)} · ${esc(decision.reason)}</p>${decision.suggested_id && !sw.tasks?.[decision.task]?.required_agent
          ? btn(N.api.isSidecarHosted?.() ? 'Discuss in chat' : 'Copy profile request', 'suggest') + btn('Keep current team', 'decline') : ''}</div>` : ''}`;
    if (focus) Array.from(body.querySelectorAll('[data-work]')).find(b => b.dataset.work === focus)?.focus();
    body.onclick = async e => {
      const target = e.target.closest('[data-work]');
      if (!target || sw.swarm_id !== current) return;
      switch (target.dataset.work) {
        case 'more-deliveries': e.stopPropagation?.(); delivLimit += OUTCOME_LIST_CAP; draw(sw, o, body); break;
        case 'more-evidence': e.stopPropagation?.(); evidLimit += OUTCOME_LIST_CAP; draw(sw, o, body); break;
        case 'patch': await inspectPatch(sw, o, patch, target, body.querySelector('[data-patch]')); break;
        case 'attention': {
          qs('sw-outcome').close();
          const region = qs('swarm-blockers');
          region?.scrollIntoView({block:'nearest'});
          region?.querySelector('input, button')?.focus();
          break;
        }
        case 'task':
          qs('sw-outcome').close();
          C.selectAndFocusSwarmTask(sw, task);
          break;
        case 'suggest': handoff(sw, decision.suggested_id); break;
        case 'decline': {
          if (C.isRemoteSwarm?.(sw)) return;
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
    const host = qs('sw-outcome'), toggle = qs('sw-outcome-toggle');
    if (!host || !toggle) return;
    if (boundCloseHost !== host) {
      boundCloseHost = host;
      host.addEventListener?.('close', onOutcomeClosed);
    }
    const o = sw?.outcome;
    const id = sw?.swarm_id || '';
    const enabled = o?.version === 1 && scope !== 'workspace' && !v.pendingDeepLinkTask;
    show(toggle, enabled);
    if (current !== id || !enabled) {
      if (host.open) host.close();
      current = id;
      onOutcomeClosed();
    }
    if (!enabled) return;
    const why = qs('sw-outcome-team');
    toggle.textContent = actionableCount(o) ? 'Needs input' : o.work === 'completed' || o.acceptance === 'accepted' ? 'Result' : 'Progress';
    toggle.title = displaySummary(o) || 'Plan progress';
    toggle.onclick = () => {
      host.showModal();
      const stamp = outcomeStamp(sw, o);
      const body = qs('sw-outcome-body');
      if (body && (stamp !== lastToken || !body.innerHTML)) {
        draw(sw, o, body);
        lastToken = stamp;
      }
    };
    why.onclick = () => {
      opened = !opened;
      why.setAttribute('aria-expanded', String(opened));
      show(qs('sw-outcome-routing'), opened);
      if (opened) inspect(sw);
    };
    if (!host.open) {
      if (lastToken) onOutcomeClosed();
      return;
    }
    const stamp = outcomeStamp(sw, o);
    if (stamp !== lastToken) {
      draw(sw, o, qs('sw-outcome-body'));
      lastToken = stamp;
    }
    show(qs('sw-outcome-routing'), opened);
    why.setAttribute('aria-expanded', String(opened));
  }

  N._outcomeLoaded = true;
  N.outcome = { attach, render, bindStart, onOutcomeClosed };
  if (N.swarm) N.swarm.onOutcomeClosed = onOutcomeClosed;
})(typeof window !== 'undefined' ? window : globalThis);
