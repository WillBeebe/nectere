// Run with node --test site/test_*.cjs
const { test } = require('node:test');
const assert = require('node:assert/strict');
const FariRun = require('./player/execution.js');

function mockRunner(t, actors = false) {
  const calls = [];
  const events = [
    {id: 'session', actors},
    {text: '{"step":3,"iteration":2}'},
    {text: '{"step":4,"test":false}'},
    {text: '{"Line":6,"Tokens":[1,5]}'},
    {done: true},
  ];
  t.mock.method(globalThis, 'fetch', async (url, { signal }) => {
    signal.throwIfAborted();
    calls.push(url);
    if (url === '/api/run') return new Response(events.map(o => JSON.stringify(o) + '\n').join(''));
    return new Response(null, {status: 204});
  });
  return calls;
}

test('each stream instruction waits for the player before continuing', async t => {
  const calls = mockRunner(t);
  const stream = new FariRun().events('fari 3');
  assert.deepEqual((await stream.next()).value, {step: 3, iteration: 2});
  assert.deepEqual(calls, ['/api/run']);
  assert.deepEqual((await stream.next()).value, {step: 4, test: false});
  assert.equal(calls.length, 2);
  assert.deepEqual((await stream.next()).value.Tokens, [1,5]);
  assert.ok((await stream.next()).done);
  assert.deepEqual(calls, ['/api/run', '/api/next/session', '/api/next/session']);
});

test('actor events require no acknowledgements', async t => {
  const calls = mockRunner(t, true);
  const events = [];
  for await (const event of new FariRun().events('fari 3')) events.push(event);
  assert.equal(events.length, 3);
  assert.deepEqual(calls, ['/api/run']);
});

test('editing a paused run cancels its wait and prevents the next instruction', async t => {
  const calls = mockRunner(t);
  const task = new FariRun();
  const stream = task.events('fari 3');
  await stream.next();
  task.setPaused(true);
  const wait = task.hold(1000, () => 1);
  task.stop();
  await assert.rejects(wait, { name: 'AbortError' });
  await assert.rejects(stream.next(), { name: 'AbortError' });
  assert.deepEqual(calls, ['/api/run']);
});
