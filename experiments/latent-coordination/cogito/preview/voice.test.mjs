import {test} from 'node:test';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {runInNewContext} from 'node:vm';
import {recognize} from '../ear/ear.mjs';
import {parseTurn, decide} from './core/model.mjs';

const file = path => readFile(new URL(path,import.meta.url));
async function pcm(name) {
  const wav = await file('./assets/' + name + '.wav');
  assert.equal(wav.toString('ascii',0,4),'RIFF');
  assert.equal(wav.toString('ascii',8,12),'WAVE');
  const fmt = wav.indexOf('fmt ') + 8;
  assert.equal(wav.readUInt16LE(fmt),1);
  assert.equal(wav.readUInt16LE(fmt+2),1);
  assert.equal(wav.readUInt32LE(fmt+4),16000);
  assert.equal(wav.readUInt16LE(fmt+14),16);
  const start = wav.indexOf('data') + 8;
  const data = new Float32Array(wav.readUInt32LE(start-4)/2);
  for (let i = 0; i < data.length; i++) data[i] = wav.readInt16LE(start+2*i)/32768;
  assert.ok(data.some(sample => Math.abs(sample)>.01));
  return data;
}
test('the worklet emits one two-second mono clip and does not play back input',async () => {
  const messages = [];
  let Processor;
  runInNewContext((await file('./recorder.mjs')).toString(),{
    sampleRate:16000, Float32Array,
    AudioWorkletProcessor: class { port = {postMessage: buf => messages.push(buf)}; },
    registerProcessor: (name,type) => {assert.equal(name,'capture-digit');Processor = type;}
  });
  const processor = new Processor();
  const audio = new Float32Array(32000);
  audio.set(await pcm('digit'),7200);
  const out = new Float32Array(128);
  for(let i=0; i<audio.length; i+=128) {
    assert.equal(processor.process([[audio.subarray(i,i+128)]],[[out]]),i+128<audio.length);
    assert.equal(out.some(Boolean),false);
  }
  assert.equal(messages.length,1);
  assert.deepEqual(messages[0],audio);
  assert.equal(recognize(messages[0]).digit,3);
  assert.equal(recognize(new Float32Array(32000)),null);
});
test('sample retracts a tentative decision, then gives the corrected route',async () => {
  const trace = JSON.parse(await file('./assets/changes.json'));
  const sample = await pcm('example');
  assert.ok(trace.at(-1)[0]<sample.length/16);
  const transitions = [];
  for(const [ms,text] of trace) {
    const p = parseTurn(text);
    const route = p.x && p.y ? decide(p.x,p.y) : null;
    if (route !== (transitions.at(-1)?.[1] ?? null)) transitions.push([ms,route]);
  }
  assert.deepEqual(transitions,[[2580,0],[3580,null],[4780,1]]);
  for(const id of [0,1,2]) assert.ok((await pcm(id)).length>1600);
});
