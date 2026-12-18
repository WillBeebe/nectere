import test from 'node:test';
import assert from 'node:assert/strict';
import { handle } from './api.mjs';
import { DEFAULT_LESSONS, packLessons, decide } from './core/model.mjs';

const url = 'https://example.invalid/v1/';
const model = 'cogito-voice-109';
const user = content => ({ role: 'user', content });
const assistant = content => ({ role: 'assistant', content });
const example = 'The first number is three. The second number is seven.';
const packed = packLessons(DEFAULT_LESSONS);

function send(options = {}) {
  return handle(new Request(url + 'chat/completions', {
    method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ model, messages: [user(example)], ...options })
  }));
}

async function chat(...messages) {
  const response = await send({ messages: messages.map(m => typeof m === 'string' ? user(m) : m) });
  assert.equal(response.status, 200);
  return response.json();
}

test('lists one model, distinguishes unknown paths and wrong methods', async () => {
  const models = await (await handle(new Request(url + 'models'))).json();
  assert.equal(models.object, 'list');
  assert.deepEqual(models.data.map(m => m.id), [model]);
  assert.equal(models.data[0].object, 'model');
  assert.equal((await handle(new Request(url + 'other'))).status, 404);
  const wrong = await handle(new Request(url + 'chat/completions'));
  assert.equal(wrong.status, 405);
  assert.equal(wrong.headers.get('allow'), 'POST');
});

test('OpenAI text envelope and Fari data agree on a complete request', async () => {
  const reply = await chat(example);
  assert.match(reply.id, /^chatcmpl-/);
  assert.equal(reply.object, 'chat.completion');
  assert.equal(reply.model, model);
  assert.ok(Number.isInteger(reply.created));
  assert.deepEqual(reply.choices, [{ index: 0, message: assistant('Route two.'), finish_reason: 'stop' }]);
  assert.deepEqual(reply.fari, { x: 3, y: 7, route: 2, packed });
  const parts = [{ type: 'text', text: 'first three' }, { type: 'text', text: 'second seven' }];
  assert.deepEqual((await chat({ role: 'system', content: '1 1' }, user(parts))).fari, reply.fari);
});

test('all 49 default requests match the known two-threshold rule', async () => {
  for (let x = 1; x <= 7; x++) {
    for (let y = 1; y <= 7; y++) {
      const expected = Number(x >= 2) + Number(y >= 7);
      const reply = await chat(x + ' ' + y);
      assert.deepEqual(reply.fari, { x, y, route: expected, packed });
      assert.equal(reply.choices[0].message.content, ['Route zero.', 'Route one.', 'Route two.'][expected]);
    }
  }
});

test('partial turns and corrections use only the user messages in this request', async () => {
  const partial = await chat('the first number is three');
  assert.deepEqual(partial.fari, { x: 3, y: null, route: null, packed });
  assert.match(partial.choices[0].message.content, /second number/i);
  const complete = await chat('first three', assistant('What is the second number?'), 'seven');
  assert.equal(complete.fari.route, 2);
  assert.equal((await chat('second seven', 'three')).fari.route, 2);
  const correction = await chat(example, assistant('Route two.'), 'No, make that one.');
  assert.deepEqual(correction.fari, { x: 3, y: 1, route: 1, packed });
  assert.equal((await chat('3 7 no make that one')).fari.route, 1);
  assert.equal((await chat('3 7', 'change the first number to one')).fari.x, 1);
  assert.equal((await chat('3 7', 'no make that')).fari.route, null);
  assert.equal((await chat('3 7', 'no make that', 'one')).fari.route, 1);
  assert.equal((await chat('second seven')).fari.x, null);
  assert.equal((await chat('No, make that one.')).fari.route, null);
});

test('unsupported questions and out-of-range values ask for valid input', async () => {
  const unknown = await chat(example, 'Write a short poem about 3 trees and 7 birds.');
  assert.equal(unknown.fari.route, null);
  assert.match(unknown.choices[0].message.content, /first number is three/);
  assert.equal((await chat('3 8')).fari.route, null);
  assert.equal((await chat('3 7', 'no make that eight')).fari.route, null);
});

test('packing changes the decision locally without affecting other calls', async () => {
  const alt = packLessons([[1,0,1], [2,0,2], [0,6,1], [0,7,2]]);
  const [a, b] = await Promise.all([send({ fari_packed: alt }), send()]);
  const custom = (await a.json()).fari;
  assert.deepEqual(custom, { x: 3, y: 7, route: decide(3, 7, alt), packed: alt });
  assert.notEqual(custom.route, 2);
  assert.deepEqual((await b.json()).fari, { x: 3, y: 7, route: 2, packed });
});

test('rejects malformed values, crossed axes, repeats, descending positions and inconsistent lessons', async () => {
  const [a,b,c,d] = DEFAULT_LESSONS;
  for (const fari_packed of [
    null, '0', [1], [0,0,0], [-1,0], [36864,0], [1.5,0], [false,0],
    ...[[a,b,d,c],[b,a,c,d],[a,a,c,d],[c,d,a,b],[[0,0,0],b,c,d],
        [a,b,[0,6,2],d],[a,[2,2,1],c,d],[a,b,c,[2,7,1]]].map(packLessons)
  ]) {
    const response = await send({ fari_packed });
    assert.equal(response.status, 400);
    assert.equal((await response.json()).error.param, 'fari_packed');
  }
});

test('SSE has a stable id, role, content, final stop, and a DONE sentinel', async () => {
  const response = await send({ stream: true });
  assert.match(response.headers.get('content-type'), /^text\/event-stream/);
  assert.equal(response.headers.get('cache-control'), 'no-store');
  const blocks = (await response.text()).trim().split('\n\n');
  assert.equal(blocks.pop(), 'data: [DONE]');
  const chunks = blocks.map(line => JSON.parse(line.slice('data: '.length)));
  assert.ok(chunks.every(c => c.object === 'chat.completion.chunk' && c.model === model &&
    c.id === chunks[0].id && c.created === chunks[0].created));
  const parts = chunks.map(c => c.choices[0]);
  assert.equal(parts[0].delta.role, 'assistant');
  assert.equal(parts.map(p => p.delta.content).join(''), 'Route two.');
  assert.equal(parts.at(-1).finish_reason, 'stop');
});

test('invalid envelopes fail before streaming and never echo the request', async () => {
  const cases = [
    [{ model: 'other' }, 404], [{ model: null }, 400], [{ stream: 1 }, 400],
    [{ messages: [] }, 400], [{ messages: [assistant('no user')] }, 400],
    [{ messages: [user([{ type: 'image_url' }])] }, 400], [{ messages: [user(null)] }, 400],
    [{ messages: [user('x'.repeat(65537))] }, 413],
    [{ stream: true, tools: [{ type: 'function', name: 'private_marker' }] }, 400]
  ];
  for (const [options, status] of cases) {
    const res = await send(options);
    assert.equal(res.status, status);
    const json = await res.json();
    assert.equal(json.error.type, 'invalid_request_error');
    assert.doesNotMatch(JSON.stringify(json), /private_marker/);
  }
  const malformed = await handle(new Request(url + 'chat/completions', { method: 'POST', body: '{' }));
  assert.equal(malformed.status, 400);
  assert.equal((await malformed.json()).error.code, 'invalid_json');
});
