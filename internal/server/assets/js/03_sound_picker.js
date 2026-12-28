(function (root) {
  'use strict';
  const N = root.__nectere = root.__nectere || {};
  const byID = id => document.getElementById(id);
  const styles = ['classic', 'symphony', 'spoken'];
  const styleKey = 'nectere.soundStyle';
  const isHidden = () => Boolean(document.hidden || N.api?.isHostOccluded?.());
  let active;
  let scrollRaf = null;
  let scrollBox = null;
  let scrollMark = null;
  let visibilityBound = false;

  function cancelScroll() {
    if (scrollRaf != null) {
      if (typeof root.cancelAnimationFrame === 'function') root.cancelAnimationFrame(scrollRaf);
      scrollRaf = null;
    }
    scrollBox = scrollMark = null;
  }

  function scheduleScroll(box, mark) {
    scrollBox = box;
    scrollMark = mark;
    if (scrollRaf != null || typeof root.requestAnimationFrame !== 'function') return;
    scrollRaf = root.requestAnimationFrame(() => {
      scrollRaf = null;
      const b = scrollBox, m = scrollMark;
      scrollBox = scrollMark = null;
      if (!b || !m || b.hidden || b.classList?.contains?.('notice-suppressed') || isHidden() || !active || byID(active) !== b) return;
      if (m.isConnected === false) return;
      if (b.scrollHeight > b.clientHeight) m.scrollIntoView({block: 'nearest'});
    });
  }

  // A delayed private utterance must never fall through to the public board
  // after the operator switches views, locks the player or closes replay.
  function caption(text, privateMessage = false) {
    const replay = byID('replay')?.open;
    let target;
    if (typeof text === 'string' && text && !isHidden()) {
      if (privateMessage) {
        if (replay && byID('tape')?.hidden === false && byID('tape-player')?.hidden === false)
          target = 'tape-caption';
      } else if (!replay) {
        target = 'board-caption';
      } else if (byID('replay-activity-view')?.hidden === false) {
        target = 'replay-caption';
      }
    }
    if (!target || target !== active) cancelScroll();
    active = target;
    for (const id of ['board-caption', 'replay-caption', 'tape-caption']) {
      const box = byID(id);
      if (!box) continue;
      const next = target === id ? text : '';
      if (box.textContent !== next) {
        if (id === target) cancelScroll();
        box.textContent = next;
        box.scrollTop = 0;
      }
      box.hidden = !next;
    }
    N.ui?.syncNoticeSlot?.();
  }

  // On-device voices can provide word offsets within the spoken sentence.
  // They do not identify positions in the original binary Fari stream.
  function word(start, length) {
    const box = active && byID(active);
    if (!box || box.hidden || isHidden() || !Number.isInteger(start) || start < 0) return;
    const text = box.textContent;
    const count = length > 0 ? length : /^\S+/u.exec(text.slice(start))?.[0].length;
    if (!count || start >= text.length) return;
    const mark = document.createElement('mark');
    mark.textContent = text.slice(start, start + count);
    box.replaceChildren(text.slice(0, start), mark, text.slice(start + count));
    scheduleScroll(box, mark);
  }

  // Only a presentation choice belongs in browser storage. Sound activation
  // and permission to read private messages are separate, transient choices.
  function bind(onChange) {
    if (!visibilityBound) {
      visibilityBound = true;
      const onVis = () => { if (isHidden()) cancelScroll(); };
      if (typeof document.addEventListener === 'function') {
        document.addEventListener('visibilitychange', onVis);
      }
      if (typeof root.addEventListener === 'function') {
        root.addEventListener('nectere:host-visibility', onVis);
      }
    }
    let style = 'classic';
    try {
      const saved = root.localStorage?.getItem(styleKey);
      if (styles.includes(saved)) style = saved;
    } catch (_) { /* Storage may be disabled. */ }
    const controls = [byID('pref-sound-style')].filter(Boolean);
    function sync() {
      for (const control of controls) {
        control.value = style;
        N.picker?.sync?.(control);
      }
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
