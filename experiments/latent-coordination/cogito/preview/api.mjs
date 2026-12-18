// The Fetch adapter has no conversation store. Callers supply the history on each turn.
import { DEFAULT_LESSONS, packLessons, unpackLessons, parseTurn, decide } from './core/model.mjs';

const MODEL = 'cogito-voice-109';
const ROUTES = ['Route zero.', 'Route one.', 'Route two.'];
const HELP = 'I can choose a route for two numbers from one to seven. Try “The first number is three. The second number is seven.”';
const HEADERS = { 'cache-control': 'no-store', 'x-content-type-options': 'nosniff' };
const LIMIT = 64 * 1024;

function failure(message, param = null, status = 400, code = 'invalid_value', extra = {}) {
  const type = status === 500 ? 'server_error' : 'invalid_request_error';
  return Response.json({ error: { message, type, param, code } }, { status, headers: { ...HEADERS, ...extra } });
}

async function readBody(request) {
  if (Number(request.headers.get('content-length')) > LIMIT)
    return failure('Send at most 64 KiB of JSON.', null, 413, 'request_too_large');
  const reader = request.body?.getReader();
  if (!reader) return failure('Send a JSON object.', null, 400, 'invalid_json');
  const decoder = new TextDecoder('utf-8', { fatal: true });
  let bytes = 0, text = '';
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      bytes += value.byteLength;
      if (bytes > LIMIT) {
        await reader.cancel();
        return failure('Send at most 64 KiB of JSON.', null, 413, 'request_too_large');
      }
      text += decoder.decode(value, { stream: true });
    }
    return JSON.parse(text + decoder.decode());
  } catch {
    return failure('Send valid UTF-8 JSON.', null, 400, 'invalid_json');
  } finally {
    reader.releaseLock();
  }
}

function validLessons(packed) {
  try {
    const [a, b, c, d] = unpackLessons(packed);
    return a[0] > 0 && a[0] < b[0] && a[1] === 0 && b[1] === 0 &&
      c[1] > 0 && c[1] < d[1] && c[0] === 0 && d[0] === 0 && a[2] === c[2];
  } catch {
    return false;
  }
}

function messageText(content) {
  if (typeof content === 'string') return content.trim();
  if (Array.isArray(content) && content.every(p => p?.type === 'text' && typeof p.text === 'string'))
    return content.map(p => p.text).join(' ').trim();
  return '';
}

function answer(messages, packed) {
  if (!Array.isArray(messages) || !messages.length || messages.length > 64 || messages.at(-1)?.role !== 'user')
    return failure('Send 1 to 64 messages ending in a user request.', 'messages');
  let state = { x: null, y: null };
  for (const msg of messages) {
    if (!['user', 'assistant', 'system', 'developer'].includes(msg?.role) ||
        msg.tool_calls !== undefined || msg.function_call !== undefined)
      return failure('Only plain text conversations are supported.', 'messages');
    const text = messageText(msg.content);
    if (!text) return failure('Each message requires nonempty text.', 'messages');
    if (msg.role === 'user') {
      if (text.length > 512) return failure('Use up to 512 characters per user turn.', 'messages');
      state = parseTurn(text, state);
    }
  }
  const { x, y } = state;
  const route = x === null || y === null ? null : decide(x, y, packed);
  const content = route !== null ? ROUTES[route] : x === null && y === null ? HELP :
    'What is the ' + (x === null ? 'first' : 'second') + ' number, from one to seven?';
  return { content, fari: { x, y, route, packed } };
}

function streamReply(meta, content) {
  // This is one decision. Frame it as SSE without simulating a token delay.
  const bytes = new TextEncoder();
  const body = new ReadableStream({
    start(controller) {
      function emit(delta, finish_reason = null) {
        const event = { ...meta, object: 'chat.completion.chunk', choices: [{ index: 0, delta, finish_reason }] };
        controller.enqueue(bytes.encode('data: ' + JSON.stringify(event) + '\n\n'));
      }
      emit({ role: 'assistant', content: '' });
      emit({ content });
      emit({}, 'stop');
      controller.enqueue(bytes.encode('data: [DONE]\n\n'));
      controller.close();
    }
  });
  return new Response(body, { headers: { ...HEADERS, 'content-type': 'text/event-stream; charset=utf-8' } });
}

export async function handle(request) {
  const path = new URL(request.url).pathname;
  const method = path === '/v1/models' ? 'GET' : path === '/v1/chat/completions' ? 'POST' : null;
  if (!method) return failure('Unknown endpoint.', null, 404, 'not_found');
  if (request.method !== method)
    return failure('Use ' + method + ' for this endpoint.', null, 405, 'method_not_allowed', { allow: method });
  if (path === '/v1/models') {
    const model = { id: MODEL, object: 'model', created: 0, owned_by: 'cogito' };
    return Response.json({ object: 'list', data: [model] }, { headers: HEADERS });
  }

  const body = await readBody(request);
  if (body instanceof Response) return body;
  if (body === null || typeof body !== 'object' || Array.isArray(body))
    return failure('Send a JSON object.');
  if (typeof body.model !== 'string' || !body.model.trim())
    return failure('Specify the model ' + MODEL + '.', 'model');
  if (body.model !== MODEL) return failure('Available model is ' + MODEL + '.', 'model', 404, 'model_not_found');
  if (body.stream !== undefined && typeof body.stream !== 'boolean')
    return failure('stream must be a boolean.', 'stream');
  if (body.n !== undefined && body.n !== 1) return failure('Only one choice is available.', 'n');
  for (const key of ['tools', 'tool_choice', 'functions', 'function_call', 'audio', 'response_format']) {
    if (body[key] != null) return failure('This demo only routes two numbers in a text message.', key);
  }
  const packed = body.fari_packed === undefined ? packLessons(DEFAULT_LESSONS) : body.fari_packed;
  if (!validLessons(packed))
    return failure('Send two packed lesson integers. Use increasing first-axis examples, then increasing second-axis examples, with the same initial route.', 'fari_packed');

  const result = answer(body.messages, packed);
  if (result instanceof Response) return result;
  const meta = { id: 'chatcmpl-' + crypto.randomUUID(), model: MODEL, created: Math.floor(Date.now() / 1000) };
  if (body.stream) return streamReply(meta, result.content);
  const message = { role: 'assistant', content: result.content };
  return Response.json({
    ...meta, object: 'chat.completion', choices: [{ index: 0, message, finish_reason: 'stop' }], fari: result.fari
  }, { headers: HEADERS });
}
