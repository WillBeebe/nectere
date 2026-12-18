import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { previewServer } from './server.mjs';

const server = previewServer();
let base;
before(async () => {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  base = 'http://127.0.0.1:' + server.address().port;
});
after(async () => {
  const closed = once(server, 'close');
  server.close();
  server.closeAllConnections();
  await closed;
});

test('serves the demo under root and /cogito/ with a canonical slash', async () => {
  const redirect = await fetch(base + '/cogito?t=1', { redirect: 'manual' });
  assert.equal(redirect.status, 308);
  assert.equal(redirect.headers.get('location'), '/cogito/?t=1');
  for (const path of ['/', '/cogito/', '/cogito/index.html']) {
    const page = await fetch(base + path);
    assert.equal(page.status, 200);
    assert.match(page.headers.get('content-type'), /^text\/html/);
    assert.match(await page.text(), /app\.mjs/);
  }
});

test('serves listed assets with correct types and keeps source tools private', async () => {
  for (const [path, type] of [
    ['/core/model.mjs', 'text/javascript'], ['/cogito/ear/digits.mjs', 'text/javascript'],
    ['/cogito/ear/ear.mjs', 'text/javascript'], ['/assets/digit.wav', 'audio/wav'],
    ['/cogito/style.css', 'text/css'], ['/mark.svg', 'image/svg+xml'],
    ['/assets/changes.json', 'application/json'], ['/cogito/assets/example.wav', 'audio/wav']
  ]) {
    const res = await fetch(base + path, { method: 'HEAD' });
    assert.equal(res.status, 200, path);
    assert.equal(res.headers.get('content-type').split(';')[0], type);
    assert.ok(Number(res.headers.get('content-length')) > 0);
    assert.equal((await res.arrayBuffer()).byteLength, 0);
  }
  for (const path of ['/server.mjs', '/cogito/api.mjs', '/core/export.py', '/ear/digits.npz', '/cogito/%2e%2e%2fREADME.md'])
    assert.equal((await fetch(base + path)).status, 404, path);
});

test('serves audio range probes and rejects invalid ranges', async () => {
  const get = range => fetch(base + '/cogito/assets/1.wav', { headers: { range } });
  const part = await get('bytes=0-3');
  assert.equal(part.status, 206);
  assert.match(part.headers.get('content-range'), /^bytes 0-3\/\d+$/);
  assert.equal(await part.text(), 'RIFF');
  assert.equal((await (await get('bytes=-12')).arrayBuffer()).byteLength, 12);
  assert.equal((await get('bytes=99-5')).status, 416);
});

test('both API prefixes support local completions and event streams', async () => {
  for (const prefix of ['/v1/', '/cogito/v1/']) {
    const { data } = await (await fetch(base + prefix + 'models')).json();
    const send = stream => fetch(base + prefix + 'chat/completions', {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ model: data[0].id, stream, messages: [{role: 'user', content: '3 7'}] })
    });
    assert.equal((await (await send(false)).json()).fari.route, 2);
    const reply = await send(true);
    assert.match(reply.headers.get('content-type'), /^text\/event-stream/);
    assert.match(await reply.text(), /Route two\.[\s\S]*data: \[DONE\]\n\n$/);
  }
});
