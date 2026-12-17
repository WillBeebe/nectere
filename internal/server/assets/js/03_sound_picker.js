(function (root) {
  'use strict';
  const N = root.__nectere = root.__nectere || {};
  const byID = id => document.getElementById(id);
  const styles = ['classic', 'symphony', 'spoken'];
  const styleKey = 'nectere.soundStyle';
  let active;

  // A delayed private utterance must never fall through to the public board
  // after the operator switches views, locks the player or closes replay.
  function caption(text, privateMessage = false) {
    const replay = byID('replay')?.open;
    let target;
    if (typeof text === 'string' && text && !document.hidden) {
      if (privateMessage) {
        if (replay && byID('tape')?.hidden === false && byID('tape-player')?.hidden === false)
          target = 'tape-caption';
      } else if (!replay) {
        target = 'board-caption';
      } else if (byID('replay-activity-view')?.hidden === false) {
        target = 'replay-caption';
      }
    }
    active = target;
    for (const id of ['board-caption', 'replay-caption', 'tape-caption']) {
      const box = byID(id);
      if (!box) continue;
      const next = target === id ? text : '';
      if (box.textContent !== next) {
        box.textContent = next;
        box.scrollTop = 0;
      }
      box.hidden = !next;
    }
  }

  // On-device voices can provide word offsets within the spoken sentence.
  // They do not identify positions in the original binary Fari stream.
  function word(start, length) {
    const box = active && byID(active);
    if (!box || box.hidden || document.hidden || !Number.isInteger(start) || start < 0) return;
    const text = box.textContent;
    const count = length > 0 ? length : /^\S+/u.exec(text.slice(start))?.[0].length;
    if (!count || start >= text.length) return;
    const mark = document.createElement('mark');
    mark.textContent = text.slice(start, start+count);
    box.replaceChildren(text.slice(0,start), mark, text.slice(start+count));
    if (box.scrollHeight > box.clientHeight) mark.scrollIntoView({block:'nearest'});
  }

  // Only a presentation choice belongs in browser storage. Sound activation
  // and permission to read private messages are separate, transient choices.
  function bind(onChange) {
    let style = 'classic';
    try {
      const saved = root.localStorage?.getItem(styleKey);
      if (styles.includes(saved)) style = saved;
    } catch (_) { /* Storage may be disabled. */ }
    const controls = [byID('pref-sound-style'), byID('replay-sound-style')].filter(Boolean);
    function sync() {
      for (const control of controls) control.value = style;
      const label = byID('tape-read-label');
      const read = byID('tape-read-text');
      if (label) label.hidden = style !== 'spoken';
      if (read) read.checked = false;
      caption('');
    }
    sync();
    for (const control of controls) {
      control.onchange = () => {
        const next = control.value;
        if (!styles.includes(next) || style === next) {
          control.value = style;
          return;
        }
        style = next;
        sync();
        try { root.localStorage?.setItem(styleKey, style); } catch (_) { /* Session only. */ }
        onChange(style);
      };
    }
    return style;
  }

  N.soundPicker = {bind, caption, word};
})(window);
