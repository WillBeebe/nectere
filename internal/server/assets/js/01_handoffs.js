(function (root) {
  'use strict';
  const N = root.__nectere = root.__nectere || {};
  // A command records a request or delivery. Only a separate lifecycle
  // event can say whether the requested work actually finished.
  const actions = {
    task_dispatch: 'A work assignment went out.',
    task_dispatch_batch: 'A group of assignments went out.',
    task_cancel: 'Someone requested a task cancellation.',
    task_create: 'A member requested new work.',
    task_claim: 'A worker asked to take a task.',
    task_mutate: 'Someone requested a change to a task.',
    task_resolve: 'The coordinator sent a task decision.',
    work_report: 'A worker sent a progress report.',
    review_request: 'A reviewer was asked to check the work.',
    witness_review: 'A reviewer sent an assessment.',
    board_post: 'A member sent a board message.',
    blackboard_put: 'A member shared a note.',
    accord_open: 'The coordinator requested a group decision.',
    accord_propose: 'A member sent a proposal update.',
    accord_vote: 'A member sent a voting request.',
    accord_resolve: 'The coordinator requested a tally.',
    mid_task_taper: 'The coordinator requested a model change.',
  };
  const milestones = {
    running: 'Work started.', waiting: 'A task is waiting.', blocked: 'A task is blocked.',
    completed: 'A task finished.', failed: 'A task failed.', skipped: 'A task was skipped.',
    cancelled: 'A task was cancelled.',
  };
  const known = (table, key) => typeof key === 'string' && Object.hasOwn(table, key) ? table[key] : '';
  function cue(kind, op) {
    return kind === 'fari' ? known(actions, op) || 'A Fari message arrived.' : known(milestones, kind);
  }

  const parsedFields = typeof WeakMap === 'function' ? new WeakMap() : null;
  const EMPTY_FIELDS = Object.freeze({});
  let utf8Decoder = null;
  function decodeUtf8(bytes) {
    utf8Decoder ||= new TextDecoder('utf-8', { fatal: true });
    return utf8Decoder.decode(bytes);
  }
  function fields(raw, frameObj) {
    if (frameObj && parsedFields) {
      const cached = parsedFields.get(frameObj);
      if (cached && cached.raw === raw) return cached.val;
    }
    let val = EMPTY_FIELDS;
    if (typeof raw === 'string' && raw.length <= 32768) {
      try {
        const value = JSON.parse(raw);
        if (value && typeof value === 'object' && !Array.isArray(value)) val = value;
      } catch (_) {}
    }
    if (frameObj && parsedFields) parsedFields.set(frameObj, { raw, val });
    return val;
  }

  // Only selected human prose is eligible, never raw envelopes, actor IDs,
  // proof fields or the worker's system prompt. Skip suspect excerpts in
  // full before shortening them. Ordinary messages can still be sensitive.
  function excerpt(raw) {
    if (typeof raw !== 'string' || raw.length > 8192) return '';
    const text = raw.replace(/\s+/gu, ' ').trim();
    if (/[{}<>\[\]`@]|:\/\/|[\u0000-\u001f\u202a-\u202e\u2066-\u2069]/u.test(text) ||
        /[a-f0-9]{12}|[a-z0-9+_\/-]{24}|\b(?:sk-|gh[pousr]_|swm-|conv-|ssh-|(?:id|key|auth)\s*[:=])/i.test(text) ||
        /bearer|authorization|cookie|password|passphrase|passcode|secret|credential|token|signature|sha256|(?:api|private|signing)[ _-]?key/i.test(text)) return '';
    if (text.length <= 144) return text;
    return Array.from(text.slice(0, 144)).slice(0, 140).join('').replace(/\s+\S*$/, '') + '…';
  }
  const quote = (intro, text) => text ? intro + ' “' + text + '”' : intro;

  function command(f, intro) {
    const data = fields(f.payload, f);
    if (data.nectere_op !== f.op) return intro;
    const req = data.request || data; // Local commands wrap the request, peer sends do not.
    let prose;
    switch (f.op) {
      case 'task_create': prose = req.tasks?.[0]?.purpose; break;
      case 'task_dispatch': case 'task_claim': case 'accord_open': prose = req.purpose; break;
      case 'task_cancel': case 'task_resolve': case 'accord_resolve': prose = req.reason; break;
      case 'work_report': prose = req.summary; break;
      case 'review_request': prose = req.report_summary; break;
      case 'witness_review': prose = req.assessment; break;
      case 'board_post': prose = req.text; break;
      case 'blackboard_put': prose = req.title; break;
    }
    return quote(intro, excerpt(prose));
  }

  // Provisional parts may be cancelled. Speak only a completed message,
  // following its signed references backwards within this call and sender.
  // Never look ahead, even when replaying a fully loaded recording.
  function chunks(f, frames) {
    if (f.kind !== 'end') return [f];
    if (!Number.isInteger(f.sequence) || !Array.isArray(frames)) return [];
    const prior = part => part.op === 'ada_agent' ? part.reply_to : fields(part.payload, part).reply_to;
    const parts = [f];
    let ref = prior(f);
    for (let i = f.sequence - 2; i >= 0 && i >= f.sequence - 65 && ref; --i) {
      const p = frames[i];
      if (!p || p.op === 'recording_start' || p.op === 'recording_stop') break;
      if (p.id !== ref) continue;
      if (p.op !== f.op || p.kind !== 'part' || p.call !== f.call || p.origin !== f.origin || p.agent_swarm !== f.agent_swarm ||
          p.from !== f.from || p.to !== f.to) break;
      parts.push(p);
      ref = prior(p);
      if (!ref) return parts.reverse();
    }
    return [];
  }

  function message(f, frames, intro) {
    const parts = chunks(f, frames);
    let size = 0, isText = false;
    const symbols = [];
    for (const part of parts) {
      const tokens = part.tokens;
      if (!Array.isArray(tokens) && !(tokens instanceof Uint16Array)) return intro;
      size += tokens.length;
      if (size > 8192) return intro;
      const words = f.op === 'ada_agent' || f.op === 'ada_stream' ? part.payload : fields(part.payload, part).text;
      if (typeof words === 'string' && words) isText = true;
      for (let i = 0; i < tokens.length && symbols.length < 8; i++) {
        const n = tokens[i];
        if (!Number.isInteger(n) || n < 0 || n > 65535) return intro;
        symbols.push(n);
      }
    }
    if (!size) return intro;
    if (isText) {
      // Decode the signed symbols together. A multibyte character can
      // straddle two otherwise valid parts. Never guess at missing bytes.
      const bytes = new Uint8Array(size);
      let i = 0;
      for (const part of parts) for (const n of part.tokens) {
        if (!Number.isInteger(n) || n < 0xfd00 || n > 0xfdff) return intro;
        bytes[i++] = n & 255;
      }
      try { return quote(intro, excerpt(decodeUtf8(bytes))); }
      catch (_) { return intro; }
    }
    // Numeric glyphs need not denote characters, even in Fari's text range.
    return intro + (size === 1 ? ' Fari symbol ' : ' Fari symbols ') + symbols.join(', ') +
      (symbols.length < size ? ' and ' + (size - symbols.length) + ' more.' : '.');
  }

  function agent(f, frames, allowText) {
    // The answer crosses three signed hops. Speak its contents only on
    // the verified worker read, and describe the other handoffs by role.
    if (f.agent_swarm) {
      const reply = f.kind === 'refer';
      if (!reply && f.kind !== 'say' && f.kind !== 'end') return '';
      const name = reply ? f.from : f.to;
      const worker = name === 'calculator' ? 'calculator' : name === 'reader' ? 'reader' : 'worker';
      const intro = reply ? 'The ' + worker + ' sent back an answer.' : 'The gateway passed the request to the ' + worker + '.';
      return allowText ? message(f, frames, intro) : intro;
    }
    switch (f.kind) {
      case 'teach': return 'Ada requested an agent.';
      case 'cancel': return 'Ada cancelled the message.';
      case 'which': return 'The gateway asked Ada to run the model.';
      case 'clarify': return 'Ada returned a model response.';
      case 'refer': return 'The gateway sent the signed answer to Ada.';
      default: return ''; // Streaming fragments, acknowledgements and receipt metadata.
    }
  }

  const turns = {
    say: 'A member sent a private message.', end: 'A member finished a private message.',
    teach: 'A member shared instructions.', refer: 'A member replied.',
    which: 'A member asked for clarification.', clarify: 'A member clarified the message.',
    cancel: 'A member cancelled a message.', echo: 'A member acknowledged the message.',
  };
  function frame(f, frames, allowText = false, conversation = false) {
    if (!f) return '';
    const speakContent = allowText === true;
    switch (f.op) {
      case 'recording_start': return 'Recording started.';
      case 'recording_stop': return 'Recording stopped.';
      case 'recording_state': return '';
      case 'ada_agent':
        if (conversation && f.from === 'ada' && f.kind === 'end') {
          const intro = 'Ada sent a request.';
          return speakContent ? message(f, frames, intro) : intro;
        }
        return agent(f, frames, speakContent);
      case 'ada_stream':
        if (f.kind === 'end') return 'Ada finished sending the request.';
        if (f.kind === 'refer') return agent(f, frames, speakContent);
        return '';
      case 'nex_fari': {
        const intro = known(turns, f.kind);
        return speakContent && intro && f.kind !== 'echo' && f.kind !== 'cancel' ? message(f, frames, intro) : intro;
      }
      default: {
        const intro = known(actions, f.op);
        return speakContent && intro ? command(f, intro) : intro;
      }
    }
  }
  N.handoffs = {cue, frame};
})(window);
