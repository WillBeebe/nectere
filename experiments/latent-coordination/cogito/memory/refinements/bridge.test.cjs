'use strict'

const test = require('node:test')
const assert = require('node:assert/strict')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { Readable } = require('node:stream')
const { run } = require('./bridge.cjs')

const M = require(path.resolve(process.env.MEMORIA, 'memory.cjs'))
const room = 'refinements-v1-test'
const input = rows => Readable.from(rows.map(r => JSON.stringify(r) + '\n'))
function measured(n, outcome = 'true', pass = 1, input_count = 2) {
  const id = field => M.sha(field + n)
  return { kind: 'measured_refinement_v1', independent: true, outcome,
    candidate: { kind: 'applied_refinement_v1', goal_id: id('goal'), task_id: id('task'),
      base_head: id('before'), plan_head: id('after'), pass, input_count },
    result_hash: id('result'), evidence_hash: id('measurement') }
}
function fixture(t) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'refinement-memory-'))
  t.after(() => fs.rmSync(root, { recursive: true, force: true }))
  return { root, publish: rows => run(['publish', root, room], input(rows)),
    forecast: (version, pass = 1, count = 2) => run(['forecast', root, room, version, pass, count]) }
}

test('only independently measured outcomes pass, no writes even for a valid prefix followed by a bad row', async t => {
  const { root, publish } = fixture(t)
  const valid = measured(0)
  const candidate = valid.candidate
  const prefix = Array.from({ length: 12 }, (_, i) => measured(i + 1))
  assert.deepEqual(await run([], input(prefix)), { measured: 12, duplicates: 0, batches: 1, pending: 0 })
  for (const bad of [
    candidate, { ...valid, outcome: 'applied' }, { ...valid, outcome: true }, { ...valid, independent: false },
    { ...valid, kind: 'refinement_forecast_v1' }, { ...valid, journal: 'private' },
    { ...valid, evidence_hash: 'bad' }, { ...valid, result_hash: undefined },
    { ...valid, evidence_hash: valid.result_hash },
    ...[{ kind: 'proposed' }, { text: 'private' }, { plan_head: candidate.base_head },
      { pass: '2' }, { pass: 6 }, { input_count: 0 }, { input_count: 9 }].map(p => ({ ...valid, candidate: { ...candidate, ...p } }))
  ]) await assert.rejects(publish([...prefix, bad]), /invalid measured refinement on line 13/)
  const duplicate = JSON.stringify(valid).replace('{', '{"outcome":"false",')
  await assert.rejects(run([], Readable.from([duplicate])), /invalid measured/)
  assert.deepEqual(fs.readdirSync(root), [])
})

test('distinct measurements only, conflicts abort without writing', async t => {
  const { root, publish } = fixture(t)
  const a = measured(1), b = measured(2)
  for (const bad of [
    { ...a, outcome: 'false' }, { ...b, result_hash: a.result_hash }, { ...b, evidence_hash: a.evidence_hash },
    { ...b, candidate: { ...b.candidate, goal_id: a.candidate.goal_id } }
  ]) await assert.rejects(publish([a, bad]), /conflicting/)
  assert.deepEqual(fs.readdirSync(root), [])
})

test('complete batches, caller-retained tail, stable replays, and pinned Fari forecasts', async t => {
  const { root, publish, forecast } = fixture(t)
  const rows = Array.from({ length: 11 }, (_, i) => measured(i))
  assert.deepEqual(await publish(rows), {
    measured: 11, duplicates: 0, batches: 0, pending: 11, room, version: null, published: 0
  })
  assert.deepEqual(fs.readdirSync(root), [])
  rows.push(measured(11, 'inconclusive'), measured(12, 'false'), measured(0))
  const first = await publish(rows)
  assert.deepEqual(first, { measured: 13, duplicates: 1, batches: 1, pending: 1, room, version: first.version, published: 1 })
  assert.deepEqual(await publish(rows), { ...first, published: 0 })
  const before = await forecast(first.version)
  assert.deepEqual(before.counts, [11, 0, 1])
  assert.equal(before.prediction, 'true')
  assert.equal(before.evidence, 12)
  assert.equal((await forecast(first.version, 2)).prediction, null)
  await assert.rejects(forecast('current'), /pinned/)
  await assert.rejects(publish([...rows, before]), /invalid measured/)
  await assert.rejects(publish(rows.slice(0, 11)), /prefix/)
  await assert.rejects(publish([measured(0, 'false'), ...rows.slice(1, 12)]), /prefix/)
  rows.push(...Array.from({ length: 11 }, (_, i) => measured(13 + i, 'false')))
  rows.push(...Array.from({ length: 12 }, (_, i) => measured(24 + i, i < 6 ? 'true' : 'false', 5, 8)))
  const second = await publish(rows)
  assert.equal(second.published, 2)
  assert.equal(second.pending, 0)
  assert.notEqual(first.version, second.version)
  assert.deepEqual(await forecast(first.version), before)
  const after = await forecast(second.version)
  assert.equal(after.prediction, 'false')
  assert.deepEqual(after.counts, [11, 12, 1])
  const reader = M.reader(root, room, second.version)
  assert.equal(reader.writers, 3)
  assert.deepEqual(after.probabilities, reader.query(0, 1).probs)
  assert.equal((await forecast(second.version, 3, 3)).prediction, null)
  assert.deepEqual(reader.query(2, 2).counts, [6, 6, 0])
  for (const file of fs.readdirSync(path.join(root, room))) {
    assert.ok(!fs.readFileSync(path.join(root, room, file), 'utf8').includes(rows[0].evidence_hash))
  }
})
