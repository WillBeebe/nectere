(function (root) {
  const N = root.__nectere, C = N._swarmInternals;
  const {qs, esc, redactPaths} = N.fmt;
  const sessions = new Map();
  let active, timer, reading, expanded, bound = false;
  const clean = text => esc(redactPaths(String(text || '')));
  const keyFor = sw => JSON.stringify([sw?.swarm_id, sw?.coordinator_conversation_id || '']);
  const connection = () => N.store?.getState?.().health?.data?.ls_connected ?? N.state?.health?.ls_connected;
  const canSend = s => Boolean(s.conversation && (connection() ?? s.driver?.connected));
  const visible = () => !document.hidden && !qs('swarm-workspace').classList.contains('hidden');

  // Keep the board as the source for team messages. Chat never fabricates
  // events, projects tool logs as replies or turns a message into a review.
  function messages(s) {
    const out = [];
    for (const e of s.entries) {
      if (e.kind !== 'chat' || !e.text?.trim()) continue;
      const task = s.sw.tasks?.[e.task_name];
      out.push({by: '@' + (e.author || 'team'), text:e.text, timestamp:e.timestamp,
        task: task?.name, title:task?.purpose || task?.name});
    }
    const start = Date.parse(s.sw.created_at || '');
    for (const item of s.items) {
      if (!['user','assistant'].includes(item.role) || item.tool_name || /tool|thought|reasoning/i.test(item.kind || '')) continue;
      if (!item.text?.trim() || Date.parse(item.timestamp) < start) continue;
      const mine = item.role === 'user';
      out.push({by:mine ? 'You' : 'Coordinator', mine, text:item.text, timestamp:item.timestamp});
    }
    // Some hosts return only the latest assistant reply. Retain locally
    // acknowledged sends until the transcript reflects them, never drafts.
    for (const sent of s.acknowledged) {
      if (!out.some(m => m.mine && m.text === sent.text && (!m.timestamp ||
        Date.parse(m.timestamp) >= Date.parse(sent.timestamp) - 5000))) out.push(sent);
    }
    return out.sort((a,b) => (Date.parse(a.timestamp) || Infinity) - (Date.parse(b.timestamp) || Infinity)).slice(-40);
  }

  function paint(s, jump = false) {
    if (s !== active) return;
    const log = qs('chat-log');
    const rows = messages(s);
    const html = rows.map(m => {
      const time = Date.parse(m.timestamp);
      const stamp = Number.isFinite(time) ? new Date(time).toLocaleTimeString([], {hour:'numeric', minute:'2-digit'}) : '';
      return `<article class="chat-message${m.mine ? ' mine' : ''}"><header><strong>${clean(m.by)}</strong> <time>${esc(stamp)}</time></header>` +
        (m.task ? `<button type="button" class="btn-link" data-chat-task="${esc(m.task)}">${clean(m.title)} ↗</button>` : '') +
        `<p>${clean(m.text)}</p></article>`;
    }).join('') || '<p class="chat-idle">Team messages will appear here. Select a step to see who’s working on it.</p>';
    if (html !== s.html) {
      const follow = jump || !s.html || log.scrollHeight - log.scrollTop - log.clientHeight < 44;
      const previous = log.scrollTop;
      s.html = html;
      log.innerHTML = html;
      log.scrollTop = follow ? log.scrollHeight : previous;
    }
    controls(s);
  }

  function controls(s) {
    if (s !== active) return;
    const send = qs('chat-send'), draft = qs('chat-draft');
    const live = canSend(s);
    const blocked = s.uncertain && s.uncertain === s.draft.trim();
    send.disabled = !s.draft.trim() || s.busy || Boolean(blocked);
    send.textContent = s.busy ? '…' : live ? 'Send' : 'Copy';
    send.dataset.action = live ? 'send' : 'copy';
    draft.placeholder = live ? 'Message the coordinator…' : 'Draft a message…';
    qs('chat-target').textContent = live ? 'Coordinator' : 'Team updates';
    const status = s.notice || (live ? s.readNote : 'Copy your message into your coding chat.');
    const note = qs('chat-note');
    if (note.textContent !== status) note.textContent = status;
  }

  function stop() {
    clearTimeout(timer);
    reading?.abort();
    reading = null;
  }
  function schedule(ms) {
    clearTimeout(timer);
    if (active?.conversation && visible()) timer = setTimeout(refresh, ms);
  }
  async function refresh() {
    const s = active;
    if (!s?.conversation || reading || !visible()) return;
    const request = reading = new AbortController();
    const stale = () => active !== s || request.signal.aborted;
    try {
      if (!s.driver || (connection() == null && !s.driver.connected)) {
        const driver = await N.api.getDriver({force:!!s.driver});
        if (stale()) return;
        s.driver = driver;
      }
      if (!canSend(s)) return;
      if (s.driver?.capabilities?.supports_transcript_read === false) {
        s.readNote = 'Read coordinator replies in your coding chat.';
        return;
      }
      const reply = await N.api.getTranscript(s.conversation, {limit:40, signal:request.signal});
      if (stale()) return;
      if (reply?.conversation_id !== s.conversation || !Array.isArray(reply.items)) throw Error('Unexpected conversation');
      s.items = reply.items;
      s.readNote = '';
      paint(s);
    } catch (_) {
      if (!stale()) s.readNote = 'Couldn’t refresh replies. Check your coding chat.';
    } finally {
      if (reading === request) {
        reading = null;
        controls(s);
        if (s.driver?.capabilities?.supports_transcript_read !== false) {
          const recent = Date.now() - s.sentAt < 60000;
          schedule(!canSend(s) || s.readNote ? 30000 : recent ? 3000 : s.sw.status === 'active' && expanded ? 9000 : 45000);
        }
      }
    }
  }

  async function submit(event) {
    event.preventDefault();
    const s = active;
    if (!s || s.busy || keyFor(C.view().activeSwarm) !== s.key) return;
    const message = s.draft.trim(), live = canSend(s);
    if (!message || message === s.uncertain) return;
    // Never turn a Copy click into a send when the host reconnects.
    if (qs('chat-send').dataset.action !== (live ? 'send' : 'copy')) return controls(s);
    s.busy = true;
    s.notice = '';
    controls(s);
    try {
      if (!live) {
        await root.navigator.clipboard.writeText(message);
        s.notice = 'Copied. Paste it in your coding chat.';
        return;
      }
      const result = await N.api.postJson('/_sidecar/send-message', {conversationId:s.conversation, message});
      if (result?.ok !== true || result.conversationId !== s.conversation) throw Error('Delivery unconfirmed');
      s.sentAt = Date.now();
      s.acknowledged = [...s.acknowledged.slice(-19), {
        by:'You', mine:true, text:message, timestamp:new Date(s.sentAt).toISOString(),
      }];
      if (s.draft.trim() === message) {
        s.draft = '';
        if (active === s) qs('chat-draft').value = '';
      }
      s.notice = '';
      if (active === s) { paint(s, true); stop(); schedule(600); }
    } catch (_) {
      if (live) s.uncertain = message;
      s.notice = live ? 'Delivery uncertain. Check your chat before editing and resending.' : 'Select the draft and copy it manually.';
    } finally {
      s.busy = false;
      controls(s);
    }
  }

  function setExpanded(next) {
    expanded = next;
    qs('plan-chat').classList.toggle('compact', !expanded);
    const toggle = qs('chat-toggle');
    toggle.setAttribute('aria-expanded', String(expanded));
    toggle.title = expanded ? 'Minimize chat' : 'Expand chat';
    const log = qs('chat-log');
    log.scrollTop = log.scrollHeight;
    if (expanded && active) schedule(0);
    root.requestAnimationFrame(() => N.swarm?.reflow?.());
  }
  function bind() {
    bound = true;
    const draft = qs('chat-draft');
    draft.oninput = () => {
      if (!active) return;
      active.draft = draft.value;
      active.notice = active.uncertain === draft.value.trim() ? 'Check your coding chat before retrying this message.' : '';
      controls(active);
    };
    draft.onkeydown = event => {
      if (event.key === 'Enter' && !event.shiftKey && !event.isComposing) {
        event.preventDefault();
        qs('chat-form').requestSubmit();
      }
    };
    qs('chat-form').onsubmit = submit;
    qs('chat-toggle').onclick = () => setExpanded(!expanded);
    qs('chat-log').onclick = event => {
      const id = event.target.closest('[data-chat-task]')?.dataset.chatTask;
      if (id && active?.sw.tasks?.[id] && active.key === keyFor(C.view().activeSwarm)) C.selectAndFocusSwarmTask(active.sw, id);
      else if (!expanded) setExpanded(true);
    };
    document.addEventListener('visibilitychange', () => { stop(); if (!document.hidden) schedule(0); });
    const wide = root.matchMedia('(min-width: 940px)');
    wide.addEventListener?.('change', () => setExpanded(wide.matches));
    setExpanded(expanded ?? wide.matches);
  }

  function detach() {
    stop();
    if (!active) return;
    active.items = active.entries = active.acknowledged = [];
    active.sw = active.html = null;
    if (!active.draft && !active.busy) sessions.delete(active.key);
    active = null;
  }

  function render(v) {
    if (!qs('chat-form')?.tagName || !root.matchMedia) return;
    const sw = v.activeSwarm;
    if (!sw) {
      detach();
      qs('chat-log').textContent = qs('chat-draft').value = '';
      if (v.swarmsLoaded && !v.selectedSwarmId) {
        for (const id of ['sw-outcome','plan-detail']) if (qs(id)?.open) qs(id).close();
      }
      return;
    }
    if (!bound) bind();
    const key = keyFor(sw);
    const changed = active?.key !== key;
    if (changed) {
      detach();
      active = sessions.get(key) || {key, conversation:sw.coordinator_conversation_id?.trim(), draft:'', items:[], acknowledged:[], readNote:'', notice:''};
      sessions.set(key, active);
      active.html = null;
      qs('chat-draft').value = active.draft;
    }
    active.sw = sw;
    active.entries = v.boardSwarmId === sw.swarm_id ? (v.boardEntries || []).slice(-120) : [];
    paint(active, changed);
    if (changed) schedule(0);
  }
  // The reference is ordinary editable text. Nothing is sent on selection.
  function ask(sw, t) {
    if (!active || keyFor(sw) !== active.key || keyFor(C.view().activeSwarm) !== active.key) return;
    const draft = qs('chat-draft');
    const reference = `About “${t.name}” (attempt ${t.generation || 1})`;
    if (!draft.value.includes(reference)) {
      draft.value = (draft.value ? draft.value + '\n' : '') + reference + ' ';
      draft.oninput();
    }
    C.closeSwarmInspector();
    setExpanded(true);
    draft.focus();
    draft.setSelectionRange(draft.value.length, draft.value.length);
  }

  N.planChat = {render, ask, expand() { if (bound) setExpanded(true); else expanded = true; },
    onHealth() {
      if (!active) return;
      const previous = qs('chat-send').dataset.action;
      controls(active);
      if (previous !== 'send' && canSend(active)) schedule(0);
    }};
})(typeof window !== 'undefined' ? window : globalThis);
