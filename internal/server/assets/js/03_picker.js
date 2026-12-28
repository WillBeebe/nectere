// Custom accessible select-only picker adapter keeping native <select> as source of truth.
(function (root) {
  'use strict';
  const N = (root.__nectere = root.__nectere || {});

  const PICKER_SELECTOR = [
    '#pref-sound-style',
    '#replay-source',
    '#replay-speed',
    '#tape-call',
    '#tape-mix',
    '#tape-timing',
    '#tape-speed',
    '.model-select[data-mem-model]',
    '#peers-msg-to',
    '#peers-msg-intent',
    '.qi-select',
    '.flight-trial',
  ].join(', ');

  const ROLE_CLASSES = ['model-select', 'peers-select', 'peers-select-intent', 'qi-select', 'flight-trial'];
  const SVG_NS = 'http://www.w3.org/2000/svg';
  const ESC_MAP = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' };
  const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ESC_MAP[c]);

  const adapters = typeof WeakMap === 'function' ? new WeakMap() : new Map();
  const triggerToAdapter = typeof WeakMap === 'function' ? new WeakMap() : new Map();
  let opened = null;
  let globalBound = false;
  let domObserver = null;
  let optionIdSeq = 0;
  let lastKeyOpenStamp = 0;

  function canDOM() {
    return typeof document !== 'undefined' && typeof document.createElement === 'function';
  }

  function makeSvgIcon(pathD, cls, size = 16) {
    if (typeof document.createElementNS === 'function') {
      const svg = document.createElementNS(SVG_NS, 'svg');
      svg.setAttribute('aria-hidden', 'true');
      svg.setAttribute('width', String(size));
      svg.setAttribute('height', String(size));
      svg.setAttribute('viewBox', '0 0 24 24');
      svg.setAttribute('fill', 'none');
      svg.setAttribute('stroke', 'currentColor');
      svg.setAttribute('stroke-width', '1.8');
      svg.setAttribute('stroke-linecap', 'round');
      svg.setAttribute('stroke-linejoin', 'round');
      if (cls) svg.setAttribute('class', cls);
      const path = document.createElementNS(SVG_NS, 'path');
      path.setAttribute('d', pathD);
      svg.appendChild(path);
      return svg;
    }
    const span = document.createElement('span');
    if (cls) span.className = cls;
    span.setAttribute?.('aria-hidden', 'true');
    span.innerHTML = `<svg aria-hidden="true" width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="${pathD}"/></svg>`;
    return span;
  }

  function makeChevron() {
    return makeSvgIcon('M6 9l6 6 6-6', 'picker-chevron', 16);
  }

  function checkMarkup() {
    return '<svg aria-hidden="true" width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M5 12l4 4L19 6"/></svg>';
  }

  function isSelectEl(el) {
    return Boolean(el && typeof el === 'object' && String(el.tagName || '').toUpperCase() === 'SELECT');
  }

  function escapeSelectorId(id) {
    if (typeof root.CSS?.escape === 'function') return root.CSS.escape(id);
    return String(id).replace(/[^a-zA-Z0-9_-]/g, (c) => `\\${c}`);
  }

  function resolveBaseLabel(select) {
    const aria = String(select.getAttribute?.('aria-label') || '').trim();
    if (aria) return aria;
    if (select.id && typeof document.querySelector === 'function') {
      try {
        const lbl = document.querySelector(`label[for="${escapeSelectorId(select.id)}"]`);
        const txt = String(lbl?.textContent || '').trim();
        if (txt) return txt;
      } catch (_) {}
    }
    if (typeof select.closest === 'function') {
      const wrapLbl = select.closest('label');
      if (wrapLbl) {
        const cloneTxt = String(wrapLbl.getAttribute?.('aria-label') || '').trim();
        if (cloneTxt) return cloneTxt;
      }
    }
    const title = String(select.getAttribute?.('title') || select.title || '').trim();
    return title || 'Choose option';
  }

  function collectOptions(select) {
    const out = [];
    const rawOpts = (select.options && select.options.length !== undefined && typeof select.options[0] === 'object')
      ? Array.from(select.options)
      : (typeof select.querySelectorAll === 'function' ? Array.from(select.querySelectorAll('option')) : []);
    for (let i = 0; i < rawOpts.length; i += 1) {
      const opt = rawOpts[i];
      if (!opt) continue;
      const attrVal = opt.getAttribute?.('value');
      const val = opt.value !== undefined ? String(opt.value) : (attrVal != null ? String(attrVal) : String(opt.textContent ?? ''));
      const rawTxt = String(opt.textContent ?? opt.label ?? opt.getAttribute?.('label') ?? '').trim();
      const label = rawTxt || val;
      const parent = opt.parentNode;
      const inGroup = parent && String(parent.tagName || '').toUpperCase() === 'OPTGROUP';
      const group = inGroup ? String(parent.label ?? parent.getAttribute?.('label') ?? '').trim() : '';
      const disabled = Boolean(opt.disabled || opt.getAttribute?.('disabled') !== null || (inGroup && (parent.disabled || parent.getAttribute?.('disabled') !== null)));
      const title = String(opt.title || opt.getAttribute?.('title') || '').trim();
      out.push({ index: i, value: val, label, disabled, group, title, selectedAttr: Boolean(opt.selected || opt.getAttribute?.('selected') !== null) });
    }
    return out;
  }

  function resolveSelectedIndex(select, opts) {
    if (!opts.length) return -1;
    if (Number.isInteger(select.selectedIndex)) {
      return (select.selectedIndex >= 0 && select.selectedIndex < opts.length) ? select.selectedIndex : -1;
    }
    const rawVal = select.value !== undefined && select.value !== null ? String(select.value) : null;
    if (rawVal !== null) {
      return opts.findIndex((o) => o.value === rawVal);
    }
    const byAttr = opts.findIndex((o) => o.selectedAttr);
    return byAttr >= 0 ? byAttr : 0;
  }

  function firstEnabledIndex(opts, from = 0, dir = 1) {
    if (!opts.length) return -1;
    for (let step = 0; step < opts.length; step += 1) {
      const idx = ((from + dir * step) % opts.length + opts.length) % opts.length;
      if (!opts[idx].disabled) return idx;
    }
    return -1;
  }

  function optionsSignature(opts) {
    return opts.map((o) => `${o.value}\0${o.label}\0${o.disabled ? 1 : 0}\0${o.group}`).join('\x1f');
  }

  function isSelectHidden(select) {
    return Boolean(
      select.hidden
      || select.getAttribute?.('hidden') !== null
      || select.classList?.contains?.('hidden')
    );
  }

  function isSelectDisabled(select) {
    return Boolean(select.disabled || select.getAttribute?.('disabled') !== null);
  }

  function updateListboxSelectionDOM(o, selectedIdx) {
    if (!o || !o.box) return;
    const rows = Array.from(o.box.children || []).filter((el) => el.getAttribute?.('role') === 'option');
    for (let i = 0; i < rows.length; i += 1) {
      const row = rows[i];
      const idx = Number(row.dataset?.index ?? row.getAttribute?.('data-index'));
      const on = idx === selectedIdx;
      row.setAttribute?.('aria-selected', on ? 'true' : 'false');
      const mark = row.querySelector?.('.chosenMark')
        || Array.from(row.children || []).find((c) => c.classList?.contains?.('chosenMark'));
      if (mark) mark.innerHTML = on ? checkMarkup() : '';
    }
  }

  function populateListbox(box, opts, selectedIdx) {
    const html = [];
    if (!opts.length) {
      html.push('<div class="picker10-empty" role="option" aria-selected="false" aria-disabled="true">No options available</div>');
      box.innerHTML = html.join('');
      return;
    }
    let lastGroup = '';
    for (let i = 0; i < opts.length; i += 1) {
      const o = opts[i];
      if (o.group && o.group !== lastGroup) {
        lastGroup = o.group;
        html.push(`<div class="picker10-group" role="presentation">${esc(o.group)}</div>`);
      }
      const on = i === selectedIdx;
      const optId = `picker10-opt-${++optionIdSeq}`;
      const disAttr = o.disabled ? ' aria-disabled="true"' : '';
      const titleAttr = o.title ? ` title="${esc(o.title)}"` : '';
      html.push(
        `<div role="option" id="${optId}" data-index="${i}" aria-label="${esc(o.label)}" aria-selected="${on ? 'true' : 'false'}"${disAttr}${titleAttr}>`
        + `<span class="optionMain">${esc(o.label)}</span>`
        + `<span class="chosenMark" aria-hidden="true">${on ? checkMarkup() : ''}</span>`
        + `</div>`
      );
    }
    box.innerHTML = html.join('');
  }

  function syncAdapter(ad) {
    if (!ad) return false;
    const { select, trigger, textEl } = ad;
    if (!select.isConnected || !trigger.isConnected) {
      if (opened?.adapter === ad) closePicker(false);
      return false;
    }
    const opts = collectOptions(select);
    const sig = optionsSignature(opts);
    const selIdx = resolveSelectedIndex(select, opts);
    const selOpt = selIdx >= 0 ? opts[selIdx] : null;
    const dispText = selOpt ? selOpt.label : '';
    const baseLabel = resolveBaseLabel(select);
    const disabled = isSelectDisabled(select);
    const hidden = isSelectHidden(select);
    const title = String(select.getAttribute?.('title') || select.title || '').trim();
    const roleStr = ROLE_CLASSES.filter((c) => select.classList?.contains?.(c)).join(' ');

    if (select.id) trigger.setAttribute?.('data-picker-for', select.id);
    if (roleStr) trigger.setAttribute?.('data-picker-role', roleStr);
    else trigger.removeAttribute?.('data-picker-role');

    if (textEl && textEl.textContent !== dispText) textEl.textContent = dispText;
    const nextAria = baseLabel ? (dispText ? `${baseLabel}: ${dispText}` : baseLabel) : (dispText || 'Select');
    if (trigger.getAttribute?.('aria-label') !== nextAria) trigger.setAttribute?.('aria-label', nextAria);

    trigger.disabled = disabled;
    if (disabled) trigger.setAttribute?.('aria-disabled', 'true');
    else trigger.removeAttribute?.('aria-disabled');

    trigger.hidden = hidden;
    if (hidden) trigger.setAttribute?.('hidden', '');
    else trigger.removeAttribute?.('hidden');
    trigger.classList?.toggle?.('hidden', hidden);

    if (title) trigger.setAttribute?.('title', title);
    else trigger.removeAttribute?.('title');

    ad.lastOptionsSig = sig;
    ad.lastSelectedIndex = selIdx;
    ad.lastValue = selOpt ? selOpt.value : '';
    ad.lastDisabled = disabled;
    ad.lastHidden = hidden;

    if (opened?.adapter === ad) {
      if (disabled || hidden) {
        closePicker(false);
      } else if (opened.optionsSig !== sig) {
        opened.opts = opts;
        opened.optionsSig = sig;
        opened.intrinsicWidth = null;
        populateListbox(opened.box, opts, selIdx);
        const nextHot = (selIdx >= 0 && !opts[selIdx]?.disabled) ? selIdx : firstEnabledIndex(opts, 0, 1);
        highlightOption(nextHot);
        positionPicker();
      } else {
        updateListboxSelectionDOM(opened, selIdx);
      }
    }
    return true;
  }

  function closePicker(restore = true) {
    if (!opened) return;
    const cur = opened;
    opened = null;
    if (cur.dialogHost && cur.onDialogClose) {
      cur.dialogHost.removeEventListener?.('close', cur.onDialogClose);
    }
    if (typeof cur.box.remove === 'function') cur.box.remove();
    else cur.box.parentNode?.removeChild?.(cur.box);
    cur.trigger.setAttribute?.('aria-expanded', 'false');
    cur.trigger.removeAttribute?.('aria-controls');
    if (restore && cur.trigger.isConnected !== false && !cur.trigger.disabled && !cur.trigger.hidden) {
      cur.trigger.focus?.({ preventScroll: true });
    }
  }

  function measureIntrinsicWidth(box) {
    if (!box || !box.style) return 0;
    const prevWidth = box.style.width;
    const prevLeft = box.style.left;
    const prevMaxHeight = box.style.maxHeight;
    box.style.width = 'max-content';
    box.style.left = '0px';
    box.style.maxHeight = '';
    const measured = box.scrollWidth || 0;
    box.style.width = prevWidth ?? '';
    box.style.left = prevLeft ?? '';
    box.style.maxHeight = prevMaxHeight ?? '';
    return measured;
  }

  function positionPicker() {
    if (!opened) return;
    const { trigger, box } = opened;
    if (trigger.isConnected === false || trigger.hidden || trigger.disabled) {
      closePicker(false);
      return;
    }
    const rect = trigger.getBoundingClientRect?.();
    if (!rect) return;
    const vw = Math.min(root.innerWidth || 0, document.documentElement?.clientWidth || root.innerWidth || 0) || root.innerWidth || 1024;
    const vh = root.innerHeight || document.documentElement?.clientHeight || 768;
    const pad = 12;
    const down = vh - rect.bottom - pad - 6;
    const up = rect.top - pad - 6;
    const uiScale = document.documentElement?.getAttribute?.('data-ui-scale') || '';
    if (opened.intrinsicWidth === null || opened.intrinsicScale !== uiScale) {
      opened.intrinsicWidth = measureIntrinsicWidth(box);
      opened.intrinsicScale = uiScale;
    }
    const naturalW = Math.min(420, Math.max(218, rect.width || 0, opened.intrinsicWidth + 18));
    const width = Math.max(120, Math.min(vw - pad * 2, naturalW));
    box.style.width = `${Math.round(width)}px`;

    const estHeight = Math.min(box.scrollHeight || 220, 342);
    const topSide = down < estHeight && up > down;
    const maxH = Math.min(350, Math.max(64, topSide ? up : down));
    box.style.maxHeight = `${Math.round(maxH)}px`;

    let left = rect.left;
    if (left + width > vw - pad) {
      left = Math.max(pad, rect.right - width);
    }
    left = Math.max(pad, Math.min(vw - width - pad, left));
    box.style.left = `${Math.round(left)}px`;

    const renderedH = Math.min(box.offsetHeight || box.scrollHeight || maxH, maxH);
    let top = topSide ? (rect.top - 6 - renderedH) : (rect.bottom + 6);
    top = Math.max(pad, Math.min(vh - pad - renderedH, top));
    box.style.top = `${Math.round(top)}px`;
  }

  function optionRows(box) {
    return Array.from(box?.children || []).filter((el) => el.getAttribute?.('role') === 'option' && el.id);
  }

  function highlightOption(idx) {
    if (!opened) return;
    const { box, opts } = opened;
    const rows = optionRows(box);
    if (!rows.length || !opts.length) {
      opened.idx = -1;
      box.removeAttribute?.('aria-activedescendant');
      return;
    }
    const clamped = ((idx % opts.length) + opts.length) % opts.length;
    const target = opts[clamped]?.disabled ? firstEnabledIndex(opts, clamped, 1) : clamped;
    opened.idx = target;
    let activeRow = null;
    for (let i = 0; i < rows.length; i += 1) {
      const r = rows[i];
      const rIdx = Number(r.dataset?.index ?? r.getAttribute?.('data-index'));
      const isHot = rIdx === target;
      r.classList?.toggle?.('hot', isHot);
      if (isHot) activeRow = r;
    }
    if (activeRow) {
      box.setAttribute?.('aria-activedescendant', activeRow.id);
      if (typeof activeRow.offsetTop === 'number' && typeof box.scrollTop === 'number' && typeof box.clientHeight === 'number' && box.clientHeight > 0) {
        if (activeRow.offsetTop < box.scrollTop) {
          box.scrollTop = Math.max(0, activeRow.offsetTop - 4);
        } else if (activeRow.offsetTop + (activeRow.offsetHeight || 0) > box.scrollTop + box.clientHeight) {
          box.scrollTop = activeRow.offsetTop + (activeRow.offsetHeight || 0) - box.clientHeight + 4;
        }
      }
    } else {
      box.removeAttribute?.('aria-activedescendant');
    }
  }

  function dispatchSelectChange(select) {
    if (typeof root.Event === 'function' && typeof select.dispatchEvent === 'function') {
      select.dispatchEvent(new root.Event('change', { bubbles: true }));
      return;
    }
    if (typeof select.dispatchEvent === 'function') {
      select.dispatchEvent({ type: 'change', bubbles: true, target: select });
      return;
    }
    if (typeof select.onchange === 'function') {
      select.onchange({ type: 'change', bubbles: true, target: select });
    }
  }

  function commitPicker(idx) {
    if (!opened) return;
    const { select, opts, adapter } = opened;
    const opt = opts[idx];
    if (!opt || opt.disabled) return;
    const prevIdx = resolveSelectedIndex(select, opts);
    const nextIdx = opt.index;
    const nextVal = opt.value;
    const changed = prevIdx !== nextIdx;
    closePicker(true);
    if (changed) {
      if (Number.isInteger(select.selectedIndex)) {
        try { select.selectedIndex = nextIdx; } catch (_) {}
        if (String(select.value ?? '') !== nextVal) {
          select.value = nextVal;
        }
      } else {
        select.value = nextVal;
      }
    }
    syncAdapter(adapter);
    if (changed) {
      dispatchSelectChange(select);
      syncAdapter(adapter);
    }
  }

  function openPicker(trigger, dirHint = '') {
    const ad = triggerToAdapter.get(trigger);
    if (!ad) return false;
    syncAdapter(ad);
    if (ad.trigger.disabled || ad.trigger.hidden || ad.trigger.isConnected === false) return false;
    const wasSame = opened?.trigger === trigger;
    closePicker(false);
    if (wasSame) return false;

    const bb = trigger.getBoundingClientRect?.();
    const vh = root.innerHeight || document.documentElement?.clientHeight || 768;
    if (bb && (bb.bottom > vh - 16 || bb.top < 10)) {
      try { trigger.scrollIntoView?.({ block: 'nearest', behavior: 'instant' }); } catch (_) {
        trigger.scrollIntoView?.({ block: 'nearest' });
      }
    }

    const opts = collectOptions(ad.select);
    const sig = optionsSignature(opts);
    const selIdx = resolveSelectedIndex(ad.select, opts);
    const box = document.createElement('div');
    box.className = 'picker10';
    box.setAttribute?.('role', 'listbox');
    box.setAttribute?.('aria-label', resolveBaseLabel(ad.select));
    box.id = 'nectere-picker-listbox';
    box.tabIndex = -1;
    populateListbox(box, opts, selIdx);

    trigger.setAttribute?.('aria-expanded', 'true');
    trigger.setAttribute?.('aria-controls', box.id);

    const dialogHost = typeof trigger.closest === 'function' ? trigger.closest('dialog[open]') : null;
    const portalHost = dialogHost || document.body || document.documentElement || trigger.parentNode;
    portalHost?.appendChild?.(box);

    const onDialogClose = () => closePicker(false);
    if (dialogHost && typeof dialogHost.addEventListener === 'function') {
      dialogHost.addEventListener('close', onDialogClose);
    }

    opened = {
      adapter: ad,
      trigger,
      select: ad.select,
      box,
      opts,
      optionsSig: sig,
      intrinsicWidth: null,
      intrinsicScale: '',
      idx: -1,
      dialogHost,
      onDialogClose,
      query: '',
      stamp: 0,
    };

    positionPicker();
    let startIdx = (selIdx >= 0 && !opts[selIdx]?.disabled) ? selIdx : firstEnabledIndex(opts, 0, 1);
    if (dirHint === 'first') startIdx = firstEnabledIndex(opts, 0, 1);
    else if (dirHint === 'last') startIdx = firstEnabledIndex(opts, opts.length - 1, -1);
    highlightOption(startIdx);
    box.focus?.({ preventScroll: true });

    box.addEventListener?.('pointerdown', (e) => {
      e.stopPropagation?.();
    });
    box.addEventListener?.('pointermove', (e) => {
      const row = e.target?.closest?.('[role="option"]');
      if (!row || e.pointerType === 'touch' || row.getAttribute?.('aria-disabled') === 'true') return;
      const rIdx = Number(row.dataset?.index ?? row.getAttribute?.('data-index'));
      if (Number.isInteger(rIdx) && opened?.idx !== rIdx) highlightOption(rIdx);
    });
    box.addEventListener?.('click', (e) => {
      e.stopPropagation?.();
      const row = e.target?.closest?.('[role="option"]');
      if (!row || row.getAttribute?.('aria-disabled') === 'true') return;
      const rIdx = Number(row.dataset?.index ?? row.getAttribute?.('data-index'));
      if (Number.isInteger(rIdx)) commitPicker(rIdx);
    });
    return true;
  }

  function findTypeAheadMatch(o, keyChar) {
    const now = typeof root.performance?.now === 'function' ? root.performance.now() : Date.now();
    const lc = keyChar.toLowerCase();
    const within = (now - o.stamp) < 750;
    o.stamp = now;
    const candidateQuery = (within ? o.query : '') + lc;
    const len = o.opts.length;
    if (!len) return -1;

    const search = (q, startFrom) => {
      for (let step = 0; step < len; step += 1) {
        const idx = (startFrom + step) % len;
        const opt = o.opts[idx];
        if (!opt.disabled && opt.label.toLowerCase().startsWith(q)) return idx;
      }
      return -1;
    };

    const startSame = o.idx >= 0 ? o.idx : 0;
    if (candidateQuery.length > 1) {
      const exact = search(candidateQuery, startSame);
      if (exact >= 0) {
        o.query = candidateQuery;
        return exact;
      }
    }
    o.query = lc;
    const nextStart = o.idx >= 0 ? (o.idx + 1) % len : 0;
    return search(lc, nextStart);
  }

  function bindForcedColors() {
    if (typeof root.matchMedia !== 'function' || !document?.documentElement) return;
    try {
      const mql = root.matchMedia('(forced-colors: active)');
      if (!mql) return;
      const apply = (on) => {
        if (on) document.documentElement.setAttribute?.('data-forced-colors', '1');
        else document.documentElement.removeAttribute?.('data-forced-colors');
      };
      apply(Boolean(mql.matches));
      if (typeof mql.addEventListener === 'function') {
        mql.addEventListener('change', (ev) => apply(Boolean(ev.matches)));
      }
    } catch (_) {}
  }

  function bindGlobalListeners() {
    if (globalBound || !canDOM()) return;
    globalBound = true;
    bindForcedColors();

    document.addEventListener?.('click', (e) => {
      const trig = e.target?.closest?.('button.choiceTrigger');
      if (trig && triggerToAdapter.has(trig)) {
        e.preventDefault?.();
        e.stopPropagation?.();
        const now = typeof root.performance?.now === 'function' ? root.performance.now() : Date.now();
        if (e.detail === 0 && opened?.trigger === trig && (now - lastKeyOpenStamp) < 120) return;
        openPicker(trig);
        return;
      }
      const lbl = e.target?.closest?.('label[for]');
      if (lbl) {
        const forId = lbl.getAttribute?.('for');
        const sel = forId ? document.getElementById?.(forId) : null;
        const ad = sel ? adapters.get(sel) : null;
        if (ad && ad.trigger.isConnected !== false && !ad.trigger.disabled && !ad.trigger.hidden) {
          e.preventDefault?.();
          ad.trigger.focus?.({ preventScroll: true });
        }
      }
    }, true);

    document.addEventListener?.('pointerdown', (e) => {
      if (!opened) return;
      if (!opened.box.contains?.(e.target) && !opened.trigger.contains?.(e.target)) {
        closePicker(false);
      }
    }, true);

    document.addEventListener?.('keydown', (e) => {
      if (!e) return;
      const k = e.key;
      if (!opened) {
        if ((k === 'ArrowDown' || k === 'ArrowUp' || k === 'Enter' || k === ' ') && !e.ctrlKey && !e.metaKey && !e.altKey) {
          const trig = e.target?.closest?.('button.choiceTrigger');
          if (trig && triggerToAdapter.has(trig)) {
            e.preventDefault?.();
            e.stopImmediatePropagation?.();
            lastKeyOpenStamp = typeof root.performance?.now === 'function' ? root.performance.now() : Date.now();
            openPicker(trig);
          }
        }
        return;
      }
      const o = opened;
      if (k === 'Tab') {
        closePicker(true);
        return;
      }
      if (e.ctrlKey || e.metaKey || e.altKey) return;
      if (k === 'Escape') {
        e.preventDefault?.();
        e.stopImmediatePropagation?.();
        closePicker(true);
        return;
      }
      if (k === 'Enter' || k === ' ') {
        e.preventDefault?.();
        e.stopImmediatePropagation?.();
        if (o.idx >= 0 && !o.opts[o.idx]?.disabled) commitPicker(o.idx);
        return;
      }
      let dest;
      if (k === 'Home') dest = firstEnabledIndex(o.opts, 0, 1);
      else if (k === 'End') dest = firstEnabledIndex(o.opts, o.opts.length - 1, -1);
      else if (k === 'ArrowUp') dest = firstEnabledIndex(o.opts, (o.idx >= 0 ? o.idx - 1 : o.opts.length - 1), -1);
      else if (k === 'ArrowDown') dest = firstEnabledIndex(o.opts, (o.idx >= 0 ? o.idx + 1 : 0), 1);
      if (dest !== undefined) {
        e.preventDefault?.();
        e.stopImmediatePropagation?.();
        if (dest >= 0) highlightOption(dest);
        return;
      }
      if (k.length === 1) {
        e.preventDefault?.();
        e.stopImmediatePropagation?.();
        const matchIdx = findTypeAheadMatch(o, k);
        if (matchIdx >= 0) highlightOption(matchIdx);
      }
    }, true);

    document.addEventListener?.('focusin', (e) => {
      if (!opened) return;
      if (e.target !== opened.box && !opened.box.contains?.(e.target) && e.target !== opened.trigger) {
        closePicker(false);
      }
    }, true);

    root.addEventListener?.('resize', positionPicker);
    root.visualViewport?.addEventListener?.('resize', positionPicker);
    root.addEventListener?.('scroll', (e) => {
      if (!opened || e.target === opened.box) return;
      const r = opened.trigger.getBoundingClientRect?.();
      const vh = root.innerHeight || document.documentElement?.clientHeight || 768;
      if (!r || r.bottom < 4 || r.top > vh - 4) closePicker(false);
      else positionPicker();
    }, true);
  }

  function findOwnDescriptor(obj, prop) {
    let cur = obj;
    while (cur && cur !== Object.prototype) {
      const desc = Object.getOwnPropertyDescriptor(cur, prop);
      if (desc) return desc;
      cur = Object.getPrototypeOf(cur);
    }
    return null;
  }

  function wrapSelectDescriptors(select, ad) {
    if (typeof root.HTMLSelectElement !== 'function' || !(select instanceof root.HTMLSelectElement)) return;
    const proto = root.HTMLSelectElement.prototype;
    for (const prop of ['value', 'selectedIndex']) {
      const desc = findOwnDescriptor(proto, prop);
      if (!desc || typeof desc.get !== 'function' || typeof desc.set !== 'function') continue;
      try {
        Object.defineProperty(select, prop, {
          configurable: true,
          enumerable: desc.enumerable,
          get() { return desc.get.call(this); },
          set(v) {
            desc.set.call(this, v);
            syncAdapter(ad);
          },
        });
      } catch (_) {}
    }
  }

  function attachSelect(select) {
    if (!canDOM() || !isSelectEl(select) || !select.parentNode || typeof select.parentNode.insertBefore !== 'function') {
      return null;
    }
    const existing = adapters.get(select);
    if (existing && existing.trigger.parentNode === select.parentNode) {
      syncAdapter(existing);
      return existing;
    }
    bindGlobalListeners();

    const trigger = document.createElement('button');
    trigger.type = 'button';
    trigger.className = 'choiceTrigger';
    trigger.setAttribute?.('aria-haspopup', 'listbox');
    trigger.setAttribute?.('aria-expanded', 'false');

    const textEl = document.createElement('span');
    textEl.className = 'triggerText';
    trigger.appendChild?.(textEl);
    trigger.appendChild?.(makeChevron());

    select.classList?.add?.('picker-native');
    select.setAttribute?.('tabindex', '-1');
    select.setAttribute?.('aria-hidden', 'true');
    select.parentNode.insertBefore(trigger, select.nextSibling || null);

    const ad = {
      select,
      trigger,
      textEl,
      observer: null,
      lastOptionsSig: '',
      lastSelectedIndex: -1,
      lastValue: '',
      lastDisabled: false,
      lastHidden: false,
    };
    adapters.set(select, ad);
    triggerToAdapter.set(trigger, ad);

    wrapSelectDescriptors(select, ad);
    select.addEventListener?.('change', () => syncAdapter(ad));
    select.addEventListener?.('focus', () => {
      if (trigger.isConnected !== false && !trigger.disabled && !trigger.hidden) {
        trigger.focus?.({ preventScroll: true });
      }
    });

    if (typeof root.MutationObserver === 'function') {
      const obs = new root.MutationObserver(() => syncAdapter(ad));
      obs.observe(select, {
        childList: true,
        subtree: true,
        characterData: true,
        attributes: true,
        attributeFilter: ['disabled', 'hidden', 'class', 'title', 'aria-label', 'selected', 'value', 'label'],
      });
      ad.observer = obs;
    }

    syncAdapter(ad);
    return ad;
  }

  function scan(container = null) {
    if (!canDOM()) return 0;
    bindGlobalListeners();
    if (opened && (!opened.trigger.isConnected || !opened.select.isConnected)) {
      closePicker(false);
    }
    const rootNode = container || document;
    const found = [];
    if (typeof rootNode.matches === 'function' && rootNode.matches(PICKER_SELECTOR)) {
      found.push(rootNode);
    }
    if (typeof rootNode.querySelectorAll === 'function') {
      const matches = rootNode.querySelectorAll(PICKER_SELECTOR);
      for (let i = 0; i < matches.length; i += 1) found.push(matches[i]);
    }
    let count = 0;
    for (let i = 0; i < found.length; i += 1) {
      if (attachSelect(found[i])) count += 1;
    }
    return count;
  }

  function sync(target = null) {
    if (!canDOM()) return false;
    if (!target) {
      scan(document);
      return true;
    }
    const ad = adapters.get(target);
    if (ad) return syncAdapter(ad);
    return Boolean(attachSelect(target));
  }

  function ensureDomObserver() {
    if (domObserver || !canDOM() || typeof root.MutationObserver !== 'function') return;
    const target = document.body || document.documentElement;
    if (!target) return;
    domObserver = new root.MutationObserver((records) => {
      if (opened && (!opened.trigger.isConnected || !opened.select.isConnected)) {
        closePicker(false);
      }
      for (let r = 0; r < records.length; r += 1) {
        const added = records[r].addedNodes;
        if (!added || !added.length) continue;
        for (let i = 0; i < added.length; i += 1) {
          const node = added[i];
          if (node && node.nodeType === 1) scan(node);
        }
      }
    });
    domObserver.observe(target, { childList: true, subtree: true });
  }

  function init() {
    if (!canDOM()) return;
    scan(document);
    ensureDomObserver();
  }

  if (canDOM()) {
    if (document.readyState === 'loading') {
      document.addEventListener?.('DOMContentLoaded', init, { once: true });
    } else {
      init();
    }
  }

  N.picker = Object.freeze({
    SELECTOR: PICKER_SELECTOR,
    attach: attachSelect,
    scan,
    sync,
    open: (target) => {
      const ad = isSelectEl(target) ? attachSelect(target) : null;
      return openPicker(ad ? ad.trigger : target);
    },
    close: closePicker,
    isOpen: () => Boolean(opened),
    isEnhanced: (select) => adapters.has(select),
    getTrigger: (select) => adapters.get(select)?.trigger || null,
  });
})(globalThis);
