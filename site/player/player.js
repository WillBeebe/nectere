(() => {
  'use strict';

  const examples = {
    'echo_loop.fari': `fari 3
input <01><03><05><08>

# Play the phrase three times
repeat 3
    call   = a <say> $input
    answer = b <echo> $call @call
    if answer != call
        break
    end
    coda = a <say><08><05><03><01> @answer
    heard = b <echo> $coda @coda
    expect heard == coda
end`,
    'call_and_response.fari': `fari 3
# A phrase in D Dorian
input <01><03><05><08><10><08><05><03>

# Send the melody and listen for an echo
call   = a <say> $input
answer = b <echo> $call @call

if answer == call
    coda  = a <say><08><10><12><10><08><05><01> @answer
    heard = b <echo> $coda @coda
    expect heard == coda
end`,
    'snapshot.fari': `fari 1
# Choose a partial or full snapshot
input <08><10><05>

request = a <say> $input
eligible = b <echo><08><10><05> @request

if request == eligible
    choice = a <refer> "rows" @eligible
    serve /snapshot $choice
else
    choice = a <refer> "full" @eligible
    serve /snapshot $choice
end`,
    'harmony.fari': `fari 2

decision harmony
    input voices 2
    if voices == 1
        grant "solo" because "One voice sings."
    else
        if voices == 2
            grant "duet" because "Two voices sing together."
        else
            grant "choir" because "Many voices sing."
        end
    end
end`,
    'quarter_tones.fari': `fari 3
# Climb from D5 in quarter tones
low  = a <say><15><16><17><18><19><20>
mid  = b <say><21><22><23><24><25><26> @low
high = a <say><27><28><29><30><31><32> @mid

# Resolve an octave above the opening note
final = b <say><33><35><37><39> @high`,
  };

  const $ = s => document.querySelector(s);
  const source = $('#source');
  const mirror = $('#highlight');
  const lines = $('#lines');
  const cursor = document.createElement('span');
  cursor.id = 'cursor';
  const play = $('#play');
  const seek = $('#seek');
  const speed = $('#speed');
  const volume = $('#volume');
  const canvas = $('canvas');
  let native = document.documentElement.hasAttribute('data-runner');
  let run, marker;
  document.body.classList.toggle('native', native);
  if (native) $('.gutter').title = '';
  let score, position = 0, playing = false, looping = false, following = true;
  let lineStarts = [], activeRow, activeNumber, lastOffset;
  let toastTimer;
  function notify(message) {
    $('#toast').textContent = message;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => { $('#toast').textContent = ''; }, 3000);
  }

  // Find the last line or sound cell starting at or before a given position.
  function locate(list, value, key = x => x) {
    let lo = 0, hi = list.length;
    while (hi - lo > 1) {
      const mid = (lo + hi) >> 1;
      if (key(list[mid]) <= value) lo = mid;
      else hi = mid;
    }
    return lo;
  }

  const keywords = new Set(`fari input if else end expect repeat for in last break remember recalled
    memory sensory codec gorilla retain persist page serve spawn as pool threads when receives reply send to
    await within index count all any replied members confident supervisor under restarts pause resume migrate
    observation previous
    decision fail grant deny because unless defer escalate match set phrases contains starts ends
    empty and or not true false none lower trim plus minus times percent divided of min max between
    recourse prefer over best by highest lowest tiebreak lexical quorum majority unanimous veto abstain tally
    refrain encore rest first after depth return`.split(/\s+/));
  const pattern = /"[^"]*"?|#.*|<(?:[0-5]\d|6[0-3])>|<[a-z]+>|[$@][a-z]\w*|\/[\w/-]+|[a-zA-Z_]\w*|\d+(?:\.\d+)?[a-zA-Z%]*|->|[=<>!|]+/g;
  function tokenType(token) {
    if (keywords.has(token)) return 'keyword';
    if (token.startsWith('#')) return 'comment';
    if (/^["/]/.test(token)) return 'string';
    if (/^<\d/.test(token)) return 'symbol';
    if (/^<[a-z]/.test(token)) return 'kind';
    if (/^[$@]/.test(token)) return 'reference';
    if (/^\d/.test(token)) return 'number';
    if (/^[ab]$/.test(token)) return 'voice';
    if (/^[-=<>!|]/.test(token)) return 'operator';
  }

  function highlight() {
    const rows = document.createDocumentFragment();
    const numbers = document.createDocumentFragment();
    lineStarts = [];
    let start = 0;
    for (const text of source.value.split('\n')) {
      lineStarts.push(start);
      start += text.length + 1;
      const number = document.createElement('div');
      number.textContent = lineStarts.length;
      numbers.append(number);
      const row = document.createElement('span');
      row.className = 'row';
      let at = 0;
      for (const match of text.matchAll(pattern)) {
        const type = tokenType(match[0]);
        if (!type) continue;
        if (at < match.index) row.append(text.slice(at, match.index));
        const token = document.createElement('span');
        token.className = type;
        token.textContent = match[0];
        row.append(token);
        at = match.index + match[0].length;
      }
      if (at < text.length) row.append(text.slice(at));
      rows.append(row);
    }
    mirror.replaceChildren(rows, cursor);
    lines.replaceChildren(numbers);
    lastOffset = -1;
    $('#line-count').textContent = lineStarts.length + (lineStarts.length === 1 ? ' line' : ' lines');
    syncScroll();
  }

  function syncScroll() {
    mirror.scrollTop = source.scrollTop;
    mirror.scrollLeft = source.scrollLeft;
    lines.style.transform = `translateY(${-source.scrollTop}px)`;
  }
  source.addEventListener('scroll', syncScroll);

  // Let the browser measure the real text, including tabs and multi-byte characters.
  function mark(offset, width = 0, scroll = false) {
    if (offset === lastOffset && cursor.hidden === !width && !scroll) return;
    lastOffset = offset;
    const line = locate(lineStarts, offset);
    const col = offset - lineStarts[line];
    const row = mirror.children[line];
    if (activeRow !== row) {
      activeRow?.classList.remove('current');
      activeNumber?.classList.remove('current');
      activeRow = row;
      activeNumber = lines.children[line];
      row.classList.add('current');
      activeNumber.classList.add('current');
    }
    $('#position').textContent = `Ln ${line + 1}, Col ${col + 1}`;
    cursor.hidden = !width;
    if (!width) return;
    const range = document.createRange();
    let remaining = col;
    for (const child of row.childNodes) {
      const text = child.firstChild || child;
      if (remaining < text.length || !child.nextSibling) {
        range.setStart(text, remaining);
        range.setEnd(text, Math.min(text.length, remaining + width));
        break;
      }
      remaining -= text.length;
    }
    const rect = range.getBoundingClientRect();
    const bounds = mirror.getBoundingClientRect();
    const x = row.firstChild ? rect.left - bounds.left + mirror.scrollLeft : parseFloat(getComputedStyle(row).paddingLeft);
    const y = row.offsetTop;
    cursor.style.left = x + 'px';
    cursor.style.top = y + 'px';
    cursor.style.width = Math.max(2, rect.width) + 'px';
    if (scroll && following) {
      if (y < source.scrollTop || y + row.offsetHeight > source.scrollTop + source.clientHeight)
        source.scrollTop = y - source.clientHeight * 0.35;
      if (x < source.scrollLeft || x + rect.width + 6 > source.scrollLeft + source.clientWidth)
        source.scrollLeft = x - source.clientWidth * 0.15;
      syncScroll();
    }
  }

  function showCell(force = false, scroll = true) {
    if (native && marker) return mark(marker.offset, marker.width, scroll);
    const cell = score.cells[locate(score.cells, position, c => c.start)];
    if (!cell) return mark(0);
    if (force || cell.from !== lastOffset || cursor.hidden) mark(cell.from, cell.to - cell.from, scroll);
  }
  function showSelection() {
    if (document.activeElement === source && !playing && !run) mark(source.selectionStart);
  }
  document.addEventListener('selectionchange', showSelection);
  source.addEventListener('focus', showSelection);
  source.addEventListener('blur', () => showCell(true, false));
  lines.addEventListener('click', event => {
    if (native) return;
    const start = lineStarts[Number(event.target.textContent) - 1];
    if (start == null || !score.cells.length) return;
    let i = locate(score.cells, start, c => c.from);
    while (i > 0 && score.cells[i - 1].from === start) i--;
    jump(score.cells[i].start);
  });

  function clock(seconds, tenths = true) {
    const units = Math.round(seconds * 10);
    const two = n => String(n).padStart(2, '0');
    const full = two(Math.floor(units / 600)) + ':' + two(Math.floor(units / 10) % 60);
    return tenths ? full + '.' + units % 10 : full;
  }

  // Plot the envelope of the score, sampling each bar across its time window.
  function drawWave() {
    const { clientWidth: w, clientHeight: h } = canvas;
    const { duration, cells } = score;
    const scale = devicePixelRatio || 1;
    canvas.width = w * scale;
    canvas.height = h * scale;
    const ctx = canvas.getContext('2d');
    ctx.scale(scale, scale);
    const center = (h + 26) / 2;
    ctx.fillStyle = '#373a40';
    ctx.fillRect(0, center, w, 1);
    if (!duration) return;
    const rough = duration / Math.max(2, Math.floor(w / 86));
    const step = [0.1, 0.2, 0.5, 1, 2, 3, 5, 10, 15, 20, 30, 60, 120, 300, 600, 1800, 3600]
      .find(n => n >= rough) || Math.ceil(rough / 3600) * 3600;
    ctx.font = '11px ui-monospace, Menlo, monospace';
    ctx.textBaseline = 'top';
    let lastLabel = -Infinity;
    const ticks = native ? lineStarts.length : Math.floor(5 * duration / step) + 1;
    for (let i = 0; i < ticks; i++) {
      const t = native ? sourceTime(lineStarts[i]) : i * step / 5;
      const x = Math.round(t * w / duration);
      const major = native ? x - lastLabel > 64 : i % 5 === 0;
      if (major) {
        lastLabel = x;
        ctx.fillStyle = '#91959e';
        ctx.textAlign = i ? 'center' : 'left';
        if (x < w - 25) ctx.fillText(native ? 'L' + (i + 1) : clock(t, step < 1), x, 0);
        ctx.fillStyle = '#ffffff0a';
        ctx.fillRect(x, 20, 1, h - 20);
      }
      ctx.fillStyle = major ? '#55585f' : '#383b41';
      ctx.fillRect(x, 19, 1, major ? 7 : 3);
    }
    const gradient = ctx.createLinearGradient(0, 0, w, 0);
    gradient.addColorStop(0, '#bcfa76');
    gradient.addColorStop(0.35, '#76ebbb');
    gradient.addColorStop(0.68, '#76c4fb');
    gradient.addColorStop(1, '#bb9aff');
    ctx.strokeStyle = gradient;
    ctx.lineWidth = w < 600 ? 2 : 2.5;
    ctx.lineCap = 'round';
    const bars = Math.floor(w / (w < 600 ? 3.5 : 4.5));
    let index = 0;
    ctx.beginPath();
    for (let i = 0; i < bars; i++) {
      let peak = 0;
      for (let j = 0; j < 4; j++) {
        const t = duration * (i + j / 4) / bars;
        while (index + 1 < cells.length && cells[index + 1].start <= t) index++;
        const c = cells[index];
        const phase = (t - c.start) / c.duration;
        const tone = 0.71 + 0.29 * Math.sin(2.35 * c.left + (c.right ?? 1));
        peak = Math.max(peak, c.level * tone * Math.exp(-1.65 * phase));
      }
      const x = w * (i + 0.5) / bars;
      const radius = Math.max(.4, (h - 35) * peak ** 0.76 / 2);
      ctx.moveTo(x, center - radius);
      ctx.lineTo(x, center + radius);
    }
    ctx.stroke();
  }

  // The audio clock drives both the scheduler and the visual playhead. Only a
  // short window is queued, even for a large file or a long-running loop.
  let ctx, master, origin, next, timer, frame, rate = 1;
  const sounds = new Map();
  const queued = new Set();
  function sound(cell, when, offset = 0) {
    const key = [cell.left, cell.right, cell.level, cell.duration, cell.voice].join('/');
    if (!sounds.has(key)) sounds.set(key, FariSound.buffer(ctx, cell, rate));
    const voice = ctx.createBufferSource();
    voice.buffer = sounds.get(key);
    voice.connect(master);
    queued.add(voice);
    voice.onended = () => queued.delete(voice);
    voice.start(when, offset);
  }
  function schedule() {
    const now = ctx.currentTime;
    while (next < score.cells.length) {
      const cell = score.cells[next];
      const when = origin + cell.start / rate;
      if (when > now + 0.4) break;
      next++;
      if (when + cell.duration / rate <= now) continue;
      sound(cell, Math.max(now, when), Math.max(0, now - when));
    }
  }
  function cancel() {
    clearInterval(timer);
    cancelAnimationFrame(frame);
    for (const voice of queued) voice.stop();
    queued.clear();
  }
  function timeNow() {
    return Math.max(0, Math.min(score.duration, (ctx.currentTime - origin) * rate));
  }
  function advance() {
    position = timeNow();
    if (position >= score.duration) {
      if (looping) jump(0);
      else pause();
      return;
    }
    paint();
    frame = requestAnimationFrame(advance);
  }
  function start() {
    cancel();
    if (position >= score.duration) position = 0;
    origin = ctx.currentTime - position / rate;
    next = locate(score.cells, position, c => c.start);
    playing = true;
    schedule();
    timer = setInterval(schedule, 100);
    frame = requestAnimationFrame(advance);
    updateControls();
  }
  function pause() {
    if (playing) position = timeNow();
    playing = false;
    cancel();
    if (document.activeElement === source && score.cells.length) {
      const { from } = score.cells[locate(score.cells, position, c => c.start)];
      source.setSelectionRange(from, from);
    }
    updateControls();
  }
  function toggle() {
    if (!score.duration) return;
    if (native) return toggleRun();
    if (playing) return pause();
    try {
      ensureAudio().catch(() => { pause(); notify('Unable to start audio in this browser.'); });
      start();
    } catch {
      pause();
      notify('Unable to start audio in this browser.');
    }
  }
  function jump(seconds) {
    position = Math.max(0, Math.min(score.duration, seconds));
    if (playing && position < score.duration) start();
    else {
      if (playing) {
        cancel();
        playing = false;
      }
      updateControls();
    }
  }
  function paint(force = false) {
    seek.value = position;
    const label = clock(position);
    if ($('#elapsed').textContent !== label) {
      $('#elapsed').textContent = label;
      seek.setAttribute('aria-valuetext', label);
    }
    $('#needle').style.left = (score.duration ? 100 * position / score.duration : 0) + '%';
    if (!playing && document.activeElement === source) showSelection();
    else showCell(force);
  }
  function updateControls() {
    const action = playing ? 'Pause' : 'Play';
    play.setAttribute('aria-label', action);
    play.title = action + ' (Space)';
    play.classList.toggle('playing', playing);
    cursor.classList.toggle('playing', playing);
    $('#state').textContent = !score.duration ? 'Empty' : playing ? 'Playing' :
      position === score.duration ? 'Ended' : position ? 'Paused' : 'Ready';
    paint(true);
  }
  play.onclick = toggle;
  seek.oninput = () => jump(seek.valueAsNumber);
  $('#restart').onclick = () => native ? resetRun() : jump(0);
  $('#loop').onclick = () => {
    looping = !looping;
    $('#loop').setAttribute('aria-pressed', looping);
  };
  $('#follow').onclick = () => {
    following = !following;
    $('#follow').setAttribute('aria-checked', following);
    if (following) showCell(true);
  };
  speed.onchange = () => {
    if (playing) position = timeNow();
    rate = Number(speed.value);
    sounds.clear();
    if (playing) start();
  };
  let previousVolume = 75;
  volume.oninput = () => {
    const level = volume.valueAsNumber;
    if (level) previousVolume = level;
    volume.style.setProperty('--val', level + '%');
    if (master) master.gain.setTargetAtTime(level / 100, ctx.currentTime, .01);
    $('#mute').classList.toggle('muted', !level);
    $('#mute').setAttribute('aria-label', level ? 'Mute' : 'Unmute');
    $('#mute').title = (level ? 'Mute' : 'Unmute') + ' (M)';
  };
  $('#mute').onclick = () => {
    volume.value = volume.valueAsNumber ? 0 : previousVolume;
    volume.oninput();
  };

  function ensureAudio() {
    if (!ctx) {
      ctx = new AudioContext();
      master = ctx.createGain();
      master.connect(ctx.destination);
      master.gain.value = volume.value / 100;
    }
    return ctx.resume();
  }

  function sourceTime(offset) {
    return score.cells[locate(score.cells, offset, c => c.from)]?.start || 0;
  }

  function pointTo(line, col, width) {
    if (!lineStarts.length || line < 1 || line > lineStarts.length) return;
    const offset = lineStarts[line - 1] + col;
    marker = { offset, width };
    mark(offset, width, true);
    $('#needle').style.left = (score.duration ? 100 * sourceTime(offset) / score.duration : 0) + '%';
  }

  function setStatus(state) {
    const active = run && !run.paused;
    const action = active ? 'Pause' : run ? 'Resume' : 'Run';
    play.title = action + ' (Space)';
    play.setAttribute('aria-label', action);
    play.classList.toggle('playing', active);
    cursor.classList.toggle('playing', Boolean(run));
    $('#state').textContent = state;
    $('#state').classList.toggle('error', state === 'Error');
    $('#progress').textContent = state === 'Ready' ? 'Ready to run' : state;
  }

  function clearRun() {
    run?.stop();
    run = marker = null;
    $('#events').replaceChildren();
    $('#trace').hidden = true;
    $('#step-count').textContent = '';
    $('#state').classList.remove('error');
  }

  function resetRun() {
    clearRun();
    cancel();
    position = 0;
    playing = false;
    $('#step').disabled = !score.duration;
    setStatus(score.duration ? 'Ready' : 'Empty');
    paint(true);
  }

  function mode(execute) {
    if (native === execute) return;
    resetRun();
    native = execute;
    document.body.classList.toggle('native', execute);
    $('#execute').setAttribute('aria-pressed', execute);
    $('#preview').setAttribute('aria-pressed', !execute);
    $('#decision').hidden = !execute || $('#decision').options.length < 2;
    $('.gutter').title = execute ? '' : 'Seek to this line';
    drawWave();
    if (!execute) updateControls();
  }
  $('#execute').onclick = () => mode(true);
  $('#preview').onclick = () => mode(false);
  $('#decision').onchange = resetRun;
  window.addEventListener('pagehide', () => run?.stop());

  function logEvent(text, line, result, type = '') {
    const list = $('#events');
    const item = document.createElement('li');
    if (line) {
      const num = document.createElement('small');
      num.textContent = 'L' + line;
      item.append(num);
    }
    const label = document.createElement('span');
    label.textContent = text;
    if (type) label.className = type;
    item.append(label);
    if (result != null) {
      const badge = document.createElement('b');
      badge.textContent = result;
      if (result === false) badge.className = 'false';
      item.append(badge);
    }
    list.append(item);
    if (list.children.length > 500) list.firstElementChild.remove();
    list.scrollTop = list.scrollHeight;
  }

  function toggleRun() {
    if (!run) return beginRun(false);
    run.setPaused(!run.paused);
    if (run.paused) cancel();
    setStatus(run.paused ? 'Paused' : 'Running');
  }
  $('#step').onclick = () => {
    if (!run) return beginRun(true);
    cancel();
    run.forward();
  };

  const speedValue = () => rate;
  async function instruction(task, event, text) {
    if (task.skipping) {
      task.skipping = false;
      task.setPaused(true);
    }
    task.steps++;
    $('#step-count').textContent = task.steps + (task.steps === 1 ? ' step' : ' steps');
    const code = text.trim();
    const result = event.iteration ? 'Pass ' + event.iteration : event.test;
    pointTo(event.step, text.length - text.trimStart().length, code.match(/^\S+/)?.[0].length || 1);
    setStatus(task.paused ? 'Paused' : 'Running');
    $('#progress').textContent = 'Line ' + event.step + (result != null ? ' · ' + result : '');
    logEvent(code, event.step, result);
    await task.hold(result != null ? 720 : /<[a-z]+>/.test(code) ? 160 : 420, speedValue);
  }

  // Only verified payloads sound in Run mode. A copied payload stays on its
  // reference, whereas literal notes and text advance from glyph to glyph.
  async function receipt(task, frame, line, text, voice) {
    const tokens = frame.Tokens || [];
    const glyphs = tokens.slice(0, 24).map(n => '<' + String(n).padStart(2, '0') + '>').join('');
    logEvent(frame.From + '  <' + frame.Kind + '> ' + glyphs + (tokens.length > 24 ? '…' : ''), null, null, 'output');
    if (!tokens.length || ['part', 'cancel'].includes(frame.Kind)) return;
    const payload = text.split(/["#]/, 1)[0];
    const literal = [...payload.matchAll(/<\d\d>/g)];
    const ref = payload.match(/\$\w+/);
    const quote = text[payload.length] === '"' ? payload.length : -1;
    const end = text.indexOf('"', quote + 1);
    const ms = tokens.length > 32 ? 75 : 300;
    for (const [i, note] of tokens.entries()) {
      if (task.skipping) break;
      if (literal[i]) pointTo(line, literal[i].index, 4);
      else if (ref) pointTo(line, ref.index, ref[0].length);
      else if (quote !== -1 && i < (end - quote - 1) * 2)
        pointTo(line, quote + 1 + Math.floor(i / 2), 1);
      if (ctx && master) sound({left: note, right: null, duration: ms / 1000, level: 1, voice}, ctx.currentTime);
      await task.hold(ms, speedValue);
    }
  }

  async function beginRun(manual) {
    resetRun();
    const task = run = new FariRun();
    task.setPaused(manual);
    source.blur();
    $('#trace').hidden = false;
    setStatus('Compiling');
    const code = source.value;
    const rows = code.split('\n');
    try {
      await ensureAudio();
    } catch {
      if (run === task) notify('Audio unavailable. Running silently.');
    }
    if (run !== task) return;
    try {
      for await (const event of task.events(code, $('#decision').value)) {
        if (run !== task) return;
        if (event.step) {
          await instruction(task, event, rows[event.step - 1]);
        } else if (event.Line) {
          await receipt(task, event, event.Line, rows[event.Line - 1], event.From);
        } else if (event.ReplyLine) {
          await receipt(task, event.Request, null, '', 'a');
          await receipt(task, event.Response, event.ReplyLine, rows[event.ReplyLine - 1], 'b');
        } else if (typeof event === 'string') {
          if (!event.startsWith('fari: ')) logEvent(event, null, null, 'output');
        } else {
          for (const [path, value] of Object.entries(event))
            logEvent(path + ' → ' + JSON.stringify(value), null, null, 'output');
        }
      }
      if (run !== task) return;
      run = null;
      setStatus('Finished');
      if (looping && !manual) beginRun(false);
    } catch (error) {
      if (run !== task) return;
      task.stop();
      run = null;
      const message = error.message.replace(/^(faric: score.fari: |fari: )/, '');
      const line = Number(message.match(/line (\d+)/)?.[1]);
      if (rows[line - 1]) pointTo(line, Math.max(0, rows[line - 1].search(/\S/)), 1);
      setStatus('Error');
      logEvent(message, null, null, 'error');
    }
  }

  function rebuild(name) {
    cancel();
    playing = false;
    position = 0;
    score = FariSound.score(source.value);
    const choices = Array.from(source.value.matchAll(/^[ \t]*decision[ \t]+([a-z]\w*)[ \t]*(?:#.*)?$/gm), m => new Option(m[1], m[1]));
    const selected = $('#decision').value;
    $('#decision').replaceChildren(...choices);
    if (choices.some(option => option.value === selected)) $('#decision').value = selected;
    $('#decision').hidden = !native || choices.length < 2;
    seek.max = score.duration;
    play.disabled = seek.disabled = $('#restart').disabled = !score.duration;
    $('#copy').disabled = $('#clear').disabled = !source.value;
    $('#duration').textContent = clock(score.duration);
    $('#filename').textContent = name;
    for (const button of $('#library').children)
      button.classList.toggle('chosen', button.textContent === name && examples[name] === source.value);
    highlight();
    drawWave();
    if (native) resetRun();
    else updateControls();
  }
  function load(text, name = 'untitled.fari') {
    source.value = text;
    source.setSelectionRange(0, 0);
    source.scrollLeft = source.scrollTop = 0;
    rebuild(name);
  }
  source.oninput = () => rebuild($('#filename').textContent);
  const library = $('#library');
  function menu(open) {
    library.hidden = !open;
    $('#examples').setAttribute('aria-expanded', open);
  }
  for (const [name, text] of Object.entries(examples)) {
    const option = document.createElement('button');
    option.textContent = name;
    option.onclick = event => {
      load(text, name);
      menu(false);
      if (!event.detail) $('#examples').focus();
    };
    library.append(option);
  }
  $('#examples').onclick = () => menu(library.hidden);
  document.addEventListener('click', e => {
    if (!e.target.closest('.examples')) menu(false);
    // Keep Space available to the player after a pointer click.
    if (e.detail && e.target.closest('button')) e.target.closest('button').blur();
  });
  $('#open').onclick = () => $('#file').click();
  $('#file').onchange = async event => {
    const file = event.target.files[0];
    if (!file) return;
    event.target.value = '';
    try {
      load(await file.text(), file.name);
    } catch {
      notify('Could not open that file.');
    }
  };
  $('#paste').onclick = async () => {
    try {
      const text = await navigator.clipboard.readText();
      if (text) load(text);
      else notify('Nothing to paste.');
    } catch {
      source.focus();
      source.select();
      notify('Press ⌘V or Ctrl+V to paste into the editor.');
    }
  };
  document.addEventListener('paste', e => {
    if ($('#about').open) return;
    const text = e.clipboardData.getData('text/plain');
    const example = examples[$('#filename').textContent] === source.value;
    const replaceExample = example && source.selectionStart === source.selectionEnd &&
      (text.includes('\n') || /^\s*fari [123]\b/.test(text));
    if (text && (e.target !== source || replaceExample)) {
      e.preventDefault();
      load(text);
    } else if (text && source.selectionStart === 0 && source.selectionEnd === source.value.length) {
      $('#filename').textContent = 'untitled.fari';
    }
  });
  $('#copy').onclick = async () => {
    try {
      await navigator.clipboard.writeText(source.value);
      notify('Source copied');
    } catch {
      source.focus();
      source.select();
      notify('Press ⌘C or Ctrl+C to copy the source.');
    }
  };
  $('#clear').onclick = () => { load(''); source.focus(); };
  $('#info').onclick = () => $('#about').showModal();
  document.addEventListener('keydown', e => {
    if ($('#about').open || e.isComposing) return;
    if (e.key === 'Escape' && !library.hidden) {
      menu(false);
      $('#examples').focus();
      return;
    }
    if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
      e.preventDefault();
      toggle();
      return;
    }
    if (e.metaKey || e.ctrlKey || e.altKey || e.target === source || e.target.matches('select')) return;
    if (e.code === 'Space' && !e.target.closest('button')) {
      e.preventDefault();
      if (!e.repeat) toggle();
    } else if (e.key.toLowerCase() === 'l') $('#loop').click();
    else if (e.key.toLowerCase() === 'm') $('#mute').click();
    else if (e.target !== volume && ['ArrowRight', 'ArrowLeft', 'Home'].includes(e.key)) {
      e.preventDefault();
      if (!native) jump(e.key === 'Home' ? 0 : position + (e.key === 'ArrowLeft' ? -1 : 1));
      else if (e.key === 'Home') resetRun();
      else if (e.key === 'ArrowRight') $('#step').click();
    }
  });

  const initial = native ? 'echo_loop.fari' : 'call_and_response.fari';
  load(examples[initial], initial);
  new ResizeObserver(() => {
    drawWave();
    if (!cursor.hidden) showCell(true);
  }).observe(canvas);
})();
