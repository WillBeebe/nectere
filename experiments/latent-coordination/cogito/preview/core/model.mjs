// Frozen two-axis listener. Compatible with browsers and Node, no I/O at inference.
import checkpoint from './weights.mjs';

export const DEFAULT_LESSONS = Object.freeze([
  [1, 0, 0], [2, 0, 1], [0, 6, 0], [0, 7, 1]
].map(Object.freeze));

const BASE = 8 * 8 * 3;

function integer(n, min, max, name) {
  if (!Number.isInteger(n) || n < min || n > max) {
    throw new RangeError(`${name} must be an integer in [${min}, ${max}]`);
  }
  return n;
}

function encode(row) {
  if (!Array.isArray(row) || row.length !== 3) throw new TypeError('Expected [x, y, label]');
  return (integer(row[0], 0, 7, 'lesson x') * 8 + integer(row[1], 0, 7, 'lesson y')) * 3
    + integer(row[2], 0, 2, 'label');
}

export function packLessons(rows) {
  if (!Array.isArray(rows) || rows.length !== 4) throw new TypeError('Expected four lessons');
  return [encode(rows[0]) * BASE + encode(rows[1]), encode(rows[2]) * BASE + encode(rows[3])];
}

function decode(id) {
  return [Math.floor(id / 24), Math.floor(id / 3) % 8, id % 3];
}

export function unpackLessons(packed) {
  if (!Array.isArray(packed) || packed.length !== 2) throw new TypeError('Expected two packed lessons');
  const rows = [];
  for (const id of packed) {
    integer(id, 0, BASE * BASE - 1, 'packed pair');
    rows.push(decode(Math.floor(id / BASE)), decode(id % BASE));
  }
  return rows;
}

const initial = Object.freeze(packLessons(DEFAULT_LESSONS));

function dense(layer, input) {
  const [weights, bias] = checkpoint.layers[layer];
  const out = new Float32Array(bias.length);
  for (let i = 0; i < bias.length; i++) {
    let n = bias[i];
    const row = weights[i];
    for (let j = 0; j < row.length; j++) n += row[j] * input[j];
    out[i] = layer === 3 ? n : Math.max(0, n);
  }
  return out;
}

function axis(q, a, b) {
  // The final presence bit is one because this preview requires both teachers.
  const input = new Float32Array(9);
  input[0] = (q - (a[0] + a[1])) / 3;
  input[1] = (q - (b[0] + b[1])) / 3;
  input[2 + a[2]] = 1;
  input[5 + b[2]] = 1;
  input[8] = 1;
  return dense(1, dense(0, input));
}

export function scores(x, y, packed = initial) {
  integer(x, 1, 7, 'x');
  integer(y, 1, 7, 'y');
  const [a, b, c, d] = unpackLessons(packed);
  const pooled = axis(x, a, b);
  const other = axis(y, c, d);
  for (let i = 0; i < pooled.length; i++) pooled[i] += other[i];
  return Array.from(dense(3, dense(2, pooled)));
}

export function decide(x, y, packed = initial) {
  const logits = scores(x, y, packed);
  return logits.indexOf(Math.max(...logits));
}

const words = 'zero one two three four five six seven eight nine ten eleven twelve'.split(' ');
function empty() { return {x: null, y: null, corrected: false, last: null}; }
function validSlot(value) { return Number.isInteger(value) && value >= 1 && value <= 7; }

export function parseRequest(text) {
  const {x, y, corrected} = parseTurn(text);
  return {x, y, corrected};
}

// A bounded transcript grammar, not a general extraction of numbers from arbitrary text.
// Keep partial slots. A correction to a previous value retracts that value immediately.
export function parseTurn(text, previous = null) {
  if (typeof text !== 'string' || !text.trim() || text.length > 512) return empty();
  const raw = text.toLowerCase().replace(/[’]/g, "'");
  if (/\d[.:]\d|[-+−]|\b(?:minus|negative|point|plus)\b/.test(raw)) return empty();
  const tokens = raw
    .replace(/[.,!?;:()=]/g, ' ')
    .replace(/^\s*(?:please\s+)?(?:use|try)\s+/, '')
    .replace(/\b(first|second)\s+one\s+is\b/g, '$1 is')
    .replace(/\b(?:change|make)\s+(?:the\s+)?(first|second)(?:\s+number)?(?:\s+to)?\b/g, 'fix $1')
    .replace(/\b(?:number|value)\s+(one|1|two|2)\s+is\b/g, (_, n) =>
      n === 'one' || n === '1' ? 'first' : 'second')
    .replace(/\b(?:the\s+)?(first|second|1st|2nd|x|y)\b(?:\s+(?:number|slot|value|coordinate))?(?:'s|\s+(?:is|should\s+be)\b)?/g,
      (_, k) => ['first', '1st', 'x'].includes(k) ? 'x' : 'y')
    .replace(/\b(?:make\s+(?:that|it)|change\s+(?:that|it)\s+to|i\s+mean|actually|no|sorry|correction|wait)\b/g, 'fix')
    .replace(/\b(?:please|uh|um|okay|ok)\b/g, ' ')
    .trim().split(/\s+/);
  const result = empty();
  let target = null, last = null, correcting = false, join = false;
  const priorX = validSlot(previous?.x) ? previous.x : null;
  const priorY = validSlot(previous?.y) ? previous.y : null;
  const partial = (priorX === null) !== (priorY === null);
  const priorLast = ['x', 'y'].includes(previous?.last) ? previous.last : priorY ? 'y' : priorX ? 'x' : null;
  if (partial && ['and', 'then'].includes(tokens[0])) tokens.shift();
  const bare = word => /^\d+$/.test(word) || words.includes(word);
  // Two new numbers replace a previous pair. A single number can finish a
  // partial pair, including one retracted in the preceding turn.
  if (tokens[0] === 'fix' || (partial && ['x', 'y'].includes(tokens[0]))) {
    result.x = priorX;
    result.y = priorY;
    last = priorLast;
  } else if (bare(tokens[0]) && (tokens.length === 1 || tokens[1] === 'fix')) {
    if (partial) {
      result.x = priorX;
      result.y = priorY;
      target = priorX === null ? 'x' : 'y';
    } else if (priorX === null && priorY === null) {
      target = priorLast;
    }
  }
  for (const token of tokens) {
    if (token === 'fix') {
      correcting = true;
      result.corrected = true;
      join = false;
      continue;
    }
    if (token === 'and' || token === 'then') {
      if (!last || join || target || correcting) return empty();
      join = true;
      continue;
    }
    if (token === 'x' || token === 'y') {
      target = token;
      join = false;
      continue;
    }
    const value = /^\d+$/.test(token) ? (token.length === 1 ? Number(token) : 0) : words.indexOf(token);
    if (value < 0) return empty();
    if (target === null && !correcting && last === 'y') return empty();
    const key = target ?? (correcting ? last ?? 'y' : last ? 'y' : 'x');
    if (result[key] !== null) result.corrected = true;
    result[key] = value >= 1 && value <= 7 ? value : null;
    last = key;
    target = null;
    correcting = join = false;
  }
  result.last = target ?? last ?? (correcting ? 'y' : null);
  if (correcting || target) result[result.last] = null;
  return result;
}
