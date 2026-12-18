// Node harness. Production code imports only the generated data module.
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {DEFAULT_LESSONS, packLessons, unpackLessons, decide, scores, parseRequest, parseTurn} from './model.mjs';

const defaults = [4657, 3478];
assert.deepEqual(packLessons(DEFAULT_LESSONS), defaults);
assert.deepEqual(unpackLessons(defaults), DEFAULT_LESSONS);
for (let n = 0; n < 36864; n++) {
  const pair = [n, 36863 - n];
  assert.deepEqual(packLessons(unpackLessons(pair)), pair);
}
for (const bad of [null, false, [], {}, [0], [1, 2, 3], new Array(2)]) {
  assert.throws(() => unpackLessons(bad));
}
for (const bad of [NaN, 0.1, -1, 36864, 65535, '0', true, Infinity, null, undefined]) {
  assert.throws(() => unpackLessons([bad, 0]));
  assert.throws(() => decide(3, 7, [0, bad]));
}
for (const bad of [[], null, {}, [0, 1, 2], new Array(4)]) {
  assert.throws(() => packLessons(bad));
}
for (const bad of [[3, 0], [1, 0, 0, 1], [8, 0, 0], [1, -1, 1], [2, 2, 3], ['1', 0, 2]]) {
  assert.throws(() => packLessons([bad, ...DEFAULT_LESSONS.slice(1)]));
}
for (const bad of [0, -1, 8, '3', 2.7, null, Infinity, undefined]) {
  assert.throws(() => decide(bad, 1));
  assert.throws(() => decide(2, bad));
}
assert.equal(decide(3, 7), 2);
assert.equal(decide(3, 1), 1);
assert.equal(decide(1, 1), 0);

const cases = [
  ['The first number is three. The second number is seven.', 3, 7],
  ['the first number is 3 and the second number is seven no make that one', 3, 1, true],
  ['The first number is 3. The second number is 7. Actually, make that 1.', 3, 1, true],
  ['first three second one no make that seven', 3, 7, true],
  ['3, 7', 3, 7],
  ['three and seven', 3, 7],
  ['  Three, SEVEN!  ', 3, 7],
  ['3 7', 3, 7],
  ['x=3, y=7', 3, 7],
  ['1st: 3 2nd: 7', 3, 7],
  ['The first is three and the second is seven.', 3, 7],
  ['First three', 3, null],
  ['3', 3, null],
  ['second seven', null, 7],
  ['actually make that one', null, 1, true],
  ['3 7 no make that', 3, null, true],
  ['first three actually make that two', 2, null, true],
  ['3 7 actually first 1', 1, 7, true],
  ['3 7 no make that 1 no make that 2', 3, 2, true],
  ['the first number is three the second number is', 3, null],
  ['three and', 3, null],
  ['3 8', 3, null],
  ['zero and five', null, 5],
  ['seven and twelve', 7, null],
  ['10, 4', null, 4],
  ['3 7 no make that 8', 3, null, true],
  ['three and seven cats', null, null],
  ['My plane leaves at 3:07', null, null],
  ['3.7', null, null],
  ['3:07', null, null],
  ['Please use three and seven', 3, 7],
  ['the first one is 3 and the second one is 7', 3, 7],
  ['the first number should be 3 and the second should be seven', 3, 7],
  ['3, 7 no change the second number to one', 3, 1, true],
  ['-2 3', null, null],
  ['3, 7, 1', null, null],
  ['one hundred and two', null, null],
  ['first two numbers in a sequence', null, null],
  ['someone seventy', null, null],
  ['', null, null],
  [null, null, null],
];
for (const [text, x, y, corrected = false] of cases) {
  assert.deepEqual(parseRequest(text), {x, y, corrected}, String(text));
}
const left = parseTurn('first three');
const both = parseTurn('7', left);
assert.deepEqual(left, {x: 3, y: null, last: 'x', corrected: false});
assert.deepEqual(both, {x: 3, y: 7, last: 'y', corrected: false});
assert.deepEqual(parseTurn('and seven', left), both);
assert.deepEqual(parseTurn('second seven', left), both);
assert.deepEqual(parseTurn('actually make that 2', left), {x: 2, y: null, last: 'x', corrected: true});
assert.deepEqual(parseTurn('3', parseTurn('second seven')), {...both, last: 'x'});
assert.deepEqual(parseTurn('no make that one', both), {...both, y: 1, corrected: true});
const pending = parseTurn('no make that', both);
assert.deepEqual(pending, {x: 3, y: null, last: 'y', corrected: true});
assert.deepEqual(parseTurn('8', pending), {...pending, corrected: false});
assert.deepEqual(parseTurn('7', pending), both);
assert.deepEqual(parseTurn('2 5', pending), {x: 2, y: 5, last: 'y', corrected: false});
assert.deepEqual(parseTurn('I like 7 cats', both), {x: null, y: null, last: null, corrected: false});
assert.deepEqual(parseTurn('3', both), left);
assert.deepEqual(parseTurn('first three', both), left);

const words = 'zero one two three four five six seven'.split(' ');
for (let x = 1; x <= 7; x++) {
  for (let y = 1; y <= 7; y++) {
    assert.deepEqual(parseRequest(`the first number is ${words[x]}, the second number is ${words[y]}`),
      {x, y, corrected: false});
    assert.deepEqual(parseRequest(`${x}, ${y}`), {x, y, corrected: false});
    assert.equal(decide(x, y), decide(x, y, defaults));
  }
}
console.log(`PASS: 36,864 packed pair IDs per slot, invalid inputs, ${cases.length + 98} transcripts`);

if (process.argv.includes('--parity')) {
  const {rows, queries, logits} = JSON.parse(readFileSync(0, 'utf8'));
  assert.equal(rows.length, 72);
  assert.equal(queries.length, 49);
  assert.deepEqual(rows[0], DEFAULT_LESSONS);
  let maxError = 0;
  let count = 0;
  for (const [i, examples] of rows.entries()) {
    const packed = packLessons(examples);
    for (const [j, [x, y]] of queries.entries()) {
      const reference = logits[i][j];
      const got = scores(x, y, packed);
      assert.equal(got.length, 3);
      for (let k = 0; k < 3; k++) {
        maxError = Math.max(maxError, Math.abs(got[k] - reference[k]));
      }
      assert.equal(decide(x, y, packed), reference.indexOf(Math.max(...reference)));
      count++;
    }
  }
  assert.equal(count, 3528);
  assert.ok(maxError < 0.0001, `logit drift ${maxError}`);
  console.log(`PASS: ${count} matching PyTorch choices, max absolute logit error ${maxError}`);
}
