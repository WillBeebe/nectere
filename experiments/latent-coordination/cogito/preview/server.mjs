// Local demo only. Run with node server.mjs or PORT=8788 node server.mjs.
import { readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';
import { handle } from './api.mjs';

const files = new Set([
  'index.html', 'style.css', 'app.mjs', 'orb.mjs', 'mark.svg', 'recorder.mjs',
  'core/model.mjs', 'core/weights.mjs', 'ear/ear.mjs', 'ear/digits.mjs',
  'assets/0.wav', 'assets/1.wav', 'assets/2.wav', 'assets/example.wav', 'assets/digit.wav', 'assets/changes.json'
]);
const mime = {
  html: 'text/html; charset=utf-8', css: 'text/css; charset=utf-8',
  mjs: 'text/javascript; charset=utf-8', svg: 'image/svg+xml',
  wav: 'audio/wav', json: 'application/json; charset=utf-8'
};

async function api(req, res, path) {
  const init = { method: req.method };
  if (req.method === 'POST') {
    init.body = Readable.toWeb(req);
    init.duplex = 'half';
    init.headers = new Headers();
    for (const key of ['content-type', 'content-length']) {
      if (req.headers[key]) init.headers.set(key, req.headers[key]);
    }
  }
  // The adapter needs no credentials or host information from the caller.
  const reply = await handle(new Request('http://127.0.0.1' + path, init));
  res.writeHead(reply.status, Object.fromEntries(reply.headers));
  if (!reply.body || req.method === 'HEAD') return res.end();
  await pipeline(Readable.fromWeb(reply.body), res);
}

function audioSlice(range, size) {
  const match = /^bytes=(\d*)-(\d*)$/.exec(range);
  if (!match || !(match[1] || match[2])) return null;
  const start = match[1] ? Number(match[1]) : Math.max(0, size - Number(match[2]));
  const end = match[1] && match[2] ? Math.min(size - 1, Number(match[2])) : size - 1;
  return start <= end ? [start, end] : null;
}

async function serve(req, res) {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Cache-Control', 'no-store');
  const [raw] = req.url.split('?', 1);
  const path = raw.startsWith('/cogito/') ? raw.slice('/cogito'.length) : raw;
  if (path.startsWith('/v1/')) return api(req, res, path);
  if (req.method !== 'GET' && req.method !== 'HEAD')
    return res.writeHead(405, { Allow: 'GET, HEAD' }).end();
  if (raw === '/cogito')
    return res.writeHead(308, { Location: '/cogito/' + req.url.slice(raw.length) }).end();

  const key = path === '/' ? 'index.html' : path.slice(1);
  if (!files.has(key)) return res.writeHead(404).end();
  const src = key.startsWith('ear/') ? '../' + key : './' + key;
  const data = await readFile(new URL(src, import.meta.url));
  const ext = key.split('.').pop();
  res.setHeader('Content-Type', mime[ext]);
  if (ext === 'wav') {
    res.setHeader('Accept-Ranges', 'bytes');
    // Safari probes media with a short initial byte range.
    if (req.method === 'GET' && req.headers.range) {
      const range = audioSlice(req.headers.range, data.length);
      if (!range) return res.writeHead(416, { 'Content-Range': 'bytes */' + data.length }).end();
      const [from, to] = range;
      return res.writeHead(206, {
        'Content-Range': 'bytes ' + from + '-' + to + '/' + data.length,
        'Content-Length': to - from + 1
      }).end(data.subarray(from, to + 1));
    }
  }
  res.setHeader('Content-Length', data.length);
  res.end(req.method === 'HEAD' ? undefined : data);
}

export function previewServer() {
  return createServer((req, res) => {
    serve(req, res).catch(err => {
      if (res.headersSent) return res.destroy();
      res.writeHead(err.code === 'ENOENT' ? 404 : 500).end();
    });
  });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const port = Number(process.env.PORT ?? 8787);
  if (!Number.isInteger(port) || port < 0 || port > 65535) throw new Error('Invalid PORT');
  const server = previewServer();
  server.listen(port, '127.0.0.1', () => {
    console.log('Cogito is available at http://127.0.0.1:' + server.address().port + '/cogito/');
  });
}
