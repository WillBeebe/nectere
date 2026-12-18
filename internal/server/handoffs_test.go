package server

import "testing"

func TestHandoffPhrases(t *testing.T) {
	runJSHarness(t, "handoff-phrases", []string{"assets/js/01_listen.js", "assets/js/01_handoffs.js"}, false, "", `
const {cue, frame} = window.__nectere.handoffs;
const verbs = Object.keys(window.__nectere.listenAudio.opCodes);
const statuses = ['running','completed','failed','waiting','blocked','skipped','cancelled'];
assert(new Set(verbs.map(op => cue('fari', op))).size === verbs.length, 'public deliveries have distinct descriptions');
assert(statuses.every(kind => cue(kind, 'private-name').length && !cue(kind, 'private-name').includes('private-name')), 'public lifecycle');
assert(cue('fari', '__proto__') === 'A Fari message arrived.' && !cue('constructor'), 'only fixed public labels');

const hidden = {op:'ada_agent', agent_swarm:'private-id', kind:'say', to:'private-name',
  get payload(){throw Error('read private payload')}, get tokens(){throw Error('read private tokens')}};
for (const allow of [undefined, false, 'true', 1, {}]) {
  assert(frame(hidden, [], allow) === 'The gateway passed the request to the worker.', 'content requires explicit opt-in');
  assert(frame({op:'work_report', get payload(){throw Error('read private report')}}, [], allow)
    === cue('fari','work_report'), 'default command is a fixed phrase');
}
const text = s => Uint16Array.from(new TextEncoder().encode(s), b => 0xfd00 + b);
const call = [];
function add(kind, from, to, payload, tokens, inner=false) {
  const f = {op:'ada_agent',sequence:call.length+1,kind,from,to,payload,tokens,
    call:'private-call',agent_swarm:inner?'private-worker':undefined,id:'private-receipt',root:'private-root'};
  call.push(f);
  return f;
}
add('teach','ada','gateway','private-metadata',[1]);
add('echo','gateway','ada','',[]);
const question = 'What is six times seven?';
add('part','ada','gateway',question,text(question));
add('end','ada','gateway','',[]);
add('say','gateway','calculator',question,text(question),true);
add('which','gateway','ada','private-instructions',[2]);
const numbers = new Uint16Array([42,0,65535]);
add('clarify','ada','gateway','',numbers);
add('refer','calculator','gateway','',numbers,true);
add('echo','gateway','ada','private-proof',[3]);
add('refer','gateway','ada','',numbers);
const safe = call.map(f => frame(f, call)).join(' ');
const spoken = call.map(f => frame(f, call, true)).join(' ');
assert(safe.includes('calculator') && safe.includes('Ada') && !/seven|42|private/.test(safe), 'safe role descriptions');
assert(!spoken.includes('private') && spoken.split(question).length === 2 && spoken.split('42, 0, 65535').length === 2,
  'worker handoffs speak the exact question and answer once across both ledgers');

const member = {op:'ada_agent',call:'a',agent_swarm:'b',from:'gateway',to:'reader',kind:'say'};
const say = s => ({...member, payload:s, tokens:text(s)});
assert(frame(say('A whale 🐳'), [], true).includes('A whale 🐳'), 'verified text');
assert(frame({...member,tokens:[0xfd41]}, [], true).includes('64833'), 'numeric glyphs are not inferred to be text');
assert(frame({...member,tokens:[-1]}, [], true) === frame(member), 'no interpretation of invalid glyphs');
assert(frame({...member,tokens:Array(20).fill(6)}, [], true).includes('12 more'), 'bounded numeric list');
for (const words of ['Bearer sample', 'api_key=short', 'cookie: sample', 'swm-20260101-test', 'https://example.org/',
  'signature goes here', '0'.repeat(64), '{"member_id":"private"}', '<speak>sample</speak>']) {
  assert(frame(say(words), [], true) === frame(member), 'omit sensitive or structured messages');
}
assert(frame(say('short words '.repeat(550)), [], true).length < 210, 'text stays concise');
const a = {...say('Check the '),kind:'part',id:'first',sequence:1};
const b = {...say('date.'),kind:'end',reply_to:'first',sequence:3};
const parts = [a,{...a,call:'other',id:'elsewhere'},b];
assert(!frame(a,parts,true) && frame(b,parts,true).includes('Check the date.'), 'speak only the completed request');
for (const p of [{...a,agent_swarm:'other'}, {...a,call:'other'}, {...a,kind:'cancel'}]) {
  assert(frame(b,[p,parts[1],b],true) === frame(b), 'only reconstruct the cited signed thread');
}
assert(frame(b,[null,null,b,a],true) === frame(b), 'never look forward');
const local = {op:'nex_fari',kind:'refer',payload:JSON.stringify({text:'Confirmed.',reply_to:'private'}),tokens:text('Confirmed.')};
assert(frame(local,[],true).includes('Confirmed.') && !frame(local).includes('Confirmed.'), 'local private reply');
const post = {op:'board_post',payload:JSON.stringify({nectere_op:'board_post',caller_conv_id:'private',request:{text:'Ready to ship.'}})};
assert(frame(post,[],true).includes('Ready to ship.') && !frame(post,[],true).includes('private'), 'only allowlisted prose');
const remote = {op:'task_dispatch',kind:'sent',payload:JSON.stringify({nectere_op:'task_dispatch',purpose:'Review this change.',signing_key:'private'})};
assert(frame(remote,[],true).includes('Review this change.') && !frame(remote,[],true).includes('private'), 'remote instructions');
assert(frame({...remote,payload:'{bad'},[],true) === frame(remote), 'invalid payload falls back to the operation');
assert(frame({...remote,op:'board_post'},[],true) === frame(post), 'do not narrate mismatched payloads');
assert(!frame({op:'recording_state',state:'private'}) && !frame({op:'unknown',payload:'private'},[],true), 'silent state and unknown frames');

// Verify WeakMap payload parse caching avoids double JSON.parse in chunks() + message()
// and TextDecoder is lazily instantiated once.
let parseCalls = 0, decoderCount = 0;
const origParse = JSON.parse;
const OrigTD = globalThis.TextDecoder;
JSON.parse = (s) => { parseCalls++; return origParse(s); };
globalThis.TextDecoder = class extends OrigTD { constructor(...args) { super(...args); decoderCount++; } };
const p1 = {op:'nex_fari',sequence:1,kind:'part',id:'m1',from:'a',to:'b',call:'c',payload:JSON.stringify({text:'Hello '}),tokens:text('Hello ')};
const p2 = {op:'nex_fari',sequence:2,kind:'end',id:'m2',from:'a',to:'b',call:'c',payload:JSON.stringify({reply_to:'m1',text:'world.'}),tokens:text('world.')};
assert(frame(p2, [p1, p2], true).includes('Hello world.'), 'multipart nex_fari decoded');
assert(parseCalls === 2, 'each frame payload parsed once across chunks+message, got ' + parseCalls);
frame(p2, [p1, p2], true);
assert(parseCalls === 2, 'repeated frame lookup hits WeakMap cache');
assert(decoderCount <= 1, 'TextDecoder reused across calls, got ' + decoderCount);
JSON.parse = origParse;
globalThis.TextDecoder = OrigTD;
`)
}
