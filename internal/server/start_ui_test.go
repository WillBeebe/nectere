package server

import "testing"

func TestGuidedDashboardStart(t *testing.T) {
	runJSHarness(t, "guided-start", []string{"assets/js/05_swarm_outcome.js"}, false, `
 const els = {};
 const qs = id => els[id] ||= {
    tagName:'TEXTAREA', value:'', placeholder:'Repair a failing test',
    classList:{toggle(k,b){this[k]=b;}}, focus(){this.focused=true;},
    querySelector(q){return qs(id+'/'+q)}
 };
 let hosted = false, reads = 0, calls = [];
 const C = {async handoff(prompt,conv){calls.push({prompt,conv,hosted});return hosted}};
 const N = window.__nectere={fmt:{qs,esc:String},_swarmInternals:C,api:{
   isSidecarHosted:()=>hosted, currentConvId:()=>'here',
   async fetch(url){
     assert(url==='/api/agents/inventory','only inventory is read');
     if (++reads === 1) throw Error('offline');
     return {profiles:[{id:'available',available:true,trusted:true},{id:'unknown',available:true,trusted:false}]};
   }
 }};
 `, `
 runPromise((async()=>{
   N.outcome.bindStart();
   const goal = qs('start-goal'), btn = qs('btn-empty-start-swarm'), chooser = qs('start-profiles');
   await btn.onclick();
   assert(!reads && !calls.length && btn.disabled,'no empty requests or background inventory');
   qs('start-example').onclick();
   const base = qs('start-text').textContent;
   assert(!btn.disabled && btn.textContent==='Copy request' && base.startsWith('/nectere Repair') &&
     base.includes('guided_review=true') && base.includes('independent parked verifier'),'explicit guided preview');
   await btn.onclick();
   assert(calls.length===1 && calls[0].prompt===base && !calls[0].hosted && qs('start-preview').open,'manual fallback');
   chooser.open = true;
   await chooser.ontoggle();
   assert(qs('start-inventory').textContent.includes('unavailable') && !btn.disabled,'catalog failure permits role defaults');
   await chooser.ontoggle();
   const choose = profile=>qs('start-inventory/[data-profiles]').onclick({target:{closest:()=>({dataset:{profile}})}});
   choose('unknown');
   assert(qs('start-text').textContent===base,'untrusted selection ignored');
   choose('available');
   assert(!chooser.open && qs('start-text').textContent.includes('"available"'),'optional request previewed');
   qs('start-selection/button').onclick();
   assert(qs('start-text').textContent===base,'selection removed');
   hosted = true;
   await btn.onclick();
   assert(calls.length===1 && btn.textContent==='Send to chat','host switch requires acknowledgement');
   await Promise.all([btn.onclick(),btn.onclick()]);
   await btn.onclick();
   assert(btn.disabled && calls.length===2 && calls[1].conv==='here' && calls[1].hosted,'only one send');
   goal.value='Another goal';
   goal.oninput();
   assert(!btn.disabled && reads===2,'changed goal ready');
   let started = 0;
   N.state = {health:{ls_connected:true},workspaceUris:['file:///project']};
   N.api.postJson = async (path,body) => {
     assert(path === '/_sidecar/new-conversation' && body.workspaceUris[0] === 'file:///project','new plan targets this workspace');
     assert(body.message === qs('start-text').textContent, 'sent preview unchanged');
     started++;
     return {ok:true, conversationId:'new'};
   };
   hosted=false;
   await btn.onclick();
   assert(btn.textContent==='Start plan' && started===0, 'capability change requires a fresh click');
   await Promise.all([btn.onclick(),btn.onclick()]);
   assert(started===1 && btn.disabled, 'connected browser starts one conversation');
 })());
 `)
}

func TestStartPopoversCloseLikeOtherPopovers(t *testing.T) {
	prelude := jsDOMShim + `
const els = {};
const mk = (id, cls) => (els[id] ||= Object.assign(makeEl(id, cls), {children: [], appendChild(c) { this.children.push(c); return c; }}));
['toast-region', 'freshness-btn', 'btn-swarm-switcher', 'btn-swarm-more', 'btn-sw-tokens'].forEach((id) => mk(id, ''));
['freshness-popover', 'swarm-switcher-popover', 'swarm-more-menu', 'sw-tokens-popover'].forEach((id) => mk(id, 'popover hidden'));
const details = ['start-profiles', 'start-preview'].map((id) => Object.assign(mk(id, 'details-popover'), {open: false}));
const docListeners = {};
const openDetails = () => details.filter((d) => d.open);
globalThis.document = {
  documentElement: mk('html', ''),
  getElementById: (id) => els[id] || null,
  querySelector: (sel) => (sel.includes('.details-popover[open]') ? openDetails()[0] || null : null),
  querySelectorAll: (sel) => (sel === '.details-popover[open]' ? openDetails() : []),
  addEventListener: (type, fn) => { (docListeners[type] ||= []).push(fn); },
  createElement: (tag) => mk('dyn-' + tag + Math.random(), ''),
};
globalThis.window.location = {search: '', href: 'http://127.0.0.1/', pathname: '/'};
globalThis.window.addEventListener = () => {};
globalThis.matchMedia = () => ({matches: false, addEventListener() {}});
globalThis.localStorage = {getItem: () => null, setItem() {}, removeItem() {}};
const fire = (type, e) => (docListeners[type] || []).forEach((fn) => fn(e));
const target = (inside) => ({closest: (sel) => (inside && sel.includes('.details-popover') ? inside : null)});
`
	body := `
const N = window.__nectere;
N.ui.bindPopovers();
N.ui.bindEscapeHandler();
const [profiles, preview] = details;
profiles.open = true;
fire('click', {target: target(profiles)});
assert(profiles.open, 'click inside keeps the panel open');
fire('click', {target: target(null)});
assert(!profiles.open, 'click outside closes the panel');
preview.open = true;
fire('keydown', {key: 'Escape'});
assert(!preview.open, 'Escape closes the panel');
preview.open = true;
els['btn-swarm-more'].dispatchClick();
assert(!preview.open, 'opening another popover closes the panel');
`
	runJSHarness(t, "start_popovers", appJSFixtureAssets("format", "api", "ui"), false, prelude, body)
}

func TestStartPopoversCloseLikeOtherPopovers_ShowMoreAndDialogGuard(t *testing.T) {
	prelude := jsDOMShim + `
const els = {};
const mk = (id, cls) => (els[id] ||= Object.assign(makeEl(id, cls), {
  tagName: 'DIV',
  children: [],
  appendChild(c) { this.children.push(c); return c; },
  focus() { this.focused = true; },
  querySelector(q) { return els[id + '/' + q] || null; },
}));
['toast-region', 'freshness-btn', 'btn-swarm-switcher', 'btn-swarm-more', 'btn-sw-tokens'].forEach((id) => mk(id, ''));
['freshness-popover', 'swarm-switcher-popover', 'swarm-more-menu', 'sw-tokens-popover'].forEach((id) => mk(id, 'popover hidden'));
const goal = Object.assign(mk('start-goal', ''), { tagName: 'TEXTAREA', value: '', placeholder: 'Repair a failing test' });
mk('btn-empty-start-swarm', '');
mk('start-text', '');
mk('start-note', '');
mk('start-example', '');
const sel = mk('start-selection', 'hidden');
els['start-selection/span'] = mk('start-selection/span', '');
els['start-selection/button'] = mk('start-selection/button', '');
const profiles = Object.assign(mk('start-profiles', 'details-popover'), { open: false });
els['start-profiles/summary'] = mk('start-profiles/summary', '');
const preview = Object.assign(mk('start-preview', 'details-popover'), { open: false });
const inventory = mk('start-inventory', '');
const filterInput = Object.assign(mk('start-inventory/[data-filter]', ''), { value: '' });
let activeMoreBtn = null;
const listEl = mk('start-inventory/[data-profiles]', '');
let listHtml = '';
Object.defineProperty(listEl, 'innerHTML', {
  get() { return listHtml; },
  set(v) {
    // Rewriting innerHTML detaches any previous child nodes (like the clicked Show more button).
    if (activeMoreBtn) activeMoreBtn.isConnected = false;
    listHtml = String(v || '');
    if (listHtml.includes('data-profiles-more')) {
      activeMoreBtn = {
        isConnected: true,
        dataset: { profilesMore: '1' },
        closest(sel) {
          if (sel.includes('[data-profiles-more]')) return this;
          if (!this.isConnected) return null;
          if (sel.includes('.details-popover')) return profiles;
          return null;
        },
      };
    } else {
      activeMoreBtn = null;
    }
  },
});
els['start-inventory/[data-filter]'] = filterInput;
els['start-inventory/[data-profiles]'] = listEl;
const swOutcome = Object.assign(mk('sw-outcome', 'plan-dialog'), {
  tagName: 'DIALOG',
  open: false,
  contains(node) { return Boolean(node && (node === this || node._parent === this)); },
});
const details = [profiles, preview];
const docListeners = {};
const openDetails = () => details.filter((d) => d.open);
globalThis.document = {
  documentElement: mk('html', ''),
  getElementById: (id) => els[id] || null,
  querySelector: (sel) => (sel.includes('.details-popover[open]') ? openDetails()[0] || null : null),
  querySelectorAll: (sel) => (sel === '.details-popover[open]' ? openDetails() : []),
  addEventListener: (type, fn) => { (docListeners[type] ||= []).push(fn); },
  createElement: (tag) => mk('dyn-' + tag + Math.random(), ''),
};
globalThis.window.location = { search: '', href: 'http://127.0.0.1/', pathname: '/' };
globalThis.window.addEventListener = () => {};
globalThis.matchMedia = () => ({ matches: false, addEventListener() {} });
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
const fireDoc = (type, e) => (docListeners[type] || []).forEach((fn) => fn(e));
const catalog = Array.from({ length: 55 }, (_, i) => ({
  id: 'prof-' + i,
  label: 'Profile ' + i,
  role: 'worker',
  status: 'ready',
  available: true,
  trusted: true,
}));
`
	body := `
runPromise((async () => {
  const N = window.__nectere;
  N._swarmInternals = { async handoff() { return true; } };
  N.api.isSidecarHosted = () => false;
  N.api.currentConvId = () => 'conv-1';
  N.api.fetch = async (url) => {
    assert(url === '/api/agents/inventory', 'unexpected fetch: ' + url);
    return { profiles: catalog };
  };
  N.ui.bindPopovers();
  N.outcome.bindStart();

  profiles.open = true;
  await profiles.ontoggle();
  assert(activeMoreBtn && activeMoreBtn.isConnected, 'Show more button rendered for >50 profiles');
  assert(listEl.innerHTML.includes('Show more (5 remaining)'), 'remaining count rendered');

  // Click Show more: list.onclick re-renders (detaching activeMoreBtn) and calls stopPropagation.
  const clickedBtn = activeMoreBtn;
  let stopped = false;
  const clickEv = {
    target: clickedBtn,
    stopPropagation() { stopped = true; },
    composedPath() { return [clickedBtn, listEl, profiles]; },
  };
  listEl.onclick(clickEv);
  if (!stopped) fireDoc('click', clickEv);
  assert(stopped, 'Show more handler must stopPropagation');
  assert(clickedBtn.isConnected === false, 'Show more button was detached by re-render');
  assert(profiles.open, 'clicking Show more inside #start-profiles must keep it open');
  assert(listEl.innerHTML.includes('prof-54') && !listEl.innerHTML.includes('data-profiles-more'), 'all 55 profiles shown');

  // Defense in depth: even if a detached-target click reaches document, #start-profiles stays open.
  fireDoc('click', {
    target: { isConnected: false, closest: () => null },
  });
  assert(profiles.open, 'detached target click reaching document must not close #start-profiles');

  // Defense in depth: composedPath containing .details-popover keeps #start-profiles open.
  fireDoc('click', {
    target: { isConnected: true, closest: () => null },
    composedPath: () => [{}, profiles],
  });
  assert(profiles.open, 'composedPath inside .details-popover must keep #start-profiles open');

  // Clicking inside an open <dialog id="sw-outcome"> must not dismiss popovers behind it.
  swOutcome.open = true;
  const dialogChild = { isConnected: true, _parent: swOutcome, closest: () => null };
  fireDoc('click', { target: dialogChild });
  assert(profiles.open, 'click inside open #sw-outcome must not dismiss #start-profiles');

  // Once #sw-outcome is closed, a normal outside click dismisses #start-profiles.
  swOutcome.open = false;
  fireDoc('click', { target: { isConnected: true, closest: () => null } });
  assert(!profiles.open, 'outside click with no open dialog closes #start-profiles');
})());
`
	assets := append(appJSFixtureAssets("format", "api", "ui"), "assets/js/05_swarm_outcome.js")
	runJSHarness(t, "start_popovers_show_more", assets, false, prelude, body)
}
