package server

import "testing"

func TestSoundPicker(t *testing.T) {
	runJSHarness(t, "sound-picker", []string{"assets/js/03_sound_picker.js"}, false, `
const fields={}, writes=[], changes=[];
const get=id=>fields[id] ||= {hidden:false,textContent:''};
globalThis.document={getElementById:get,hidden:false};
let stored='unknown';
globalThis.localStorage={
  getItem(k){assert(k==='nectere.soundStyle','read only sound preference');return stored},
  setItem(k,v){writes.push([k,v]);stored=v}
};
`, `
const {bind,caption}=window.__nectere.soundPicker;
const pref=get('pref-sound-style'), picker=get('replay-sound-style');
const read=get('tape-read-text'), label=get('tape-read-label');
const change=(node,value)=>{node.value=value;node.onchange()};
const init=()=>bind(mode=>changes.push(mode));
read.checked=true;
assert(init()==='classic' && pref.value===picker.value && label.hidden && !read.checked,
  'invalid preference falls back to Classic, no private permission');
change(pref,'symphony');
assert(picker.value==='symphony' && label.hidden,'menu sets replay style');
change(picker,'spoken');
assert(pref.value==='spoken' && !label.hidden && !read.checked,'Spoken makes private reading opt-in');
read.checked=true;
assert(init()==='spoken' && !read.checked && changes.join()==='symphony,spoken','restoring a style cannot enable audio');
change(picker,'unrecognized');
assert(picker.value==='spoken' && changes.length===2,'invalid option ignored');

const board=get('board-caption'), replay=get('replay-caption'), tape=get('tape-caption');
const cleared=()=>[board,replay,tape].every(n=>n.hidden && !n.textContent);
const secret='<b>private</b>';
caption('Public');
assert(board.textContent==='Public' && replay.hidden && tape.hidden,'board caption');
get('replay').open=true;
get('tape').hidden=true;
caption('Activity');
assert(replay.textContent==='Activity' && !board.textContent && tape.hidden,'replay caption replaces board');
caption(secret,true);
assert(cleared(),'private narration never enters activity');
get('replay-activity-view').hidden=true;
get('tape').hidden=false;
get('tape-player').hidden=true;
caption(secret,true);
assert(cleared(),'locked private player rejects captions');
get('tape-player').hidden=false;
caption(secret,true);
assert(!tape.hidden && tape.textContent===secret && !tape.innerHTML && board.hidden && replay.hidden,
  'private text renders literally in unlocked tape only');
caption('');
assert(cleared(),'explicit reset clears all text');
get('replay').open=false;
caption(secret,true);
assert(cleared(),'late private speech cannot enter board after close');
document.hidden=true;
caption('hidden');
assert(cleared(),'no captions in hidden tab');
assert(JSON.stringify(writes)===JSON.stringify([['nectere.soundStyle','symphony'],['nectere.soundStyle','spoken']]),
  'only chosen style names are persisted');
globalThis.localStorage={getItem(){throw Error('blocked')},setItem(){throw Error('blocked')}};
assert(init()==='classic','blocked storage defaults to Classic');
change(picker,'symphony');
assert(pref.value==='symphony' && changes.at(-1)==='symphony','styles work without storage');
`)
}
