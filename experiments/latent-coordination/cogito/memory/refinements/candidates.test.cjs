'use strict'

const assert = require('node:assert/strict')
const { spawnSync } = require('node:child_process')
const { createHash } = require('node:crypto')
const { mkdtempSync, rmSync, writeFileSync } = require('node:fs')
const { tmpdir } = require('node:os')
const { join } = require('node:path')
const { Readable } = require('node:stream')
const test = require('node:test')
const { run } = require('./bridge.cjs')
const { candidates } = require('./candidates.cjs')

const sha = s => createHash('sha256').update(s).digest('hex')
const secret = 'private-canary'

// Full SwarmSnapshot and BoardWindowResult. The status response includes
// outcomes and the board may contain commentary. Neither may label a row.
function fixture(applied = [1, 2], inputs = 2) {
  const swarm = {
    swarm_id: secret, planner: 'cogitamus', refine_plan: true, refinement_passes: 5,
    nexum_goal_id: 'a'.repeat(64), nexum_plan_head: 'base', board_seq: 30,
    tasks: {}, task_order: [], goal_purpose: secret
  }
  const board = {
    format: 'full', head_seq: 20, truncated: false, has_more: false,
    entries: [{ kind: 'chat', action: 'plan_refinement', author: 'worker', text: secret }]
  }
  function task(name, deps) {
    swarm.task_order.push(name)
    swarm.tasks[name] = {
      name, task_id: 'id:' + name, plan_registered: true, read_only: true,
      pending_deps: deps, purpose: secret, status: 'accepted', outcome: 'accepted'
    }
  }
  const deps = Array.from({ length: inputs }, (_, i) => ({ task_name: 'source' + i }))
  for (const d of deps) task(d.task_name)
  for (let pass = 1; pass <= swarm.refinement_passes; pass++) {
    const meta = {
      base_head: swarm.nexum_plan_head, pass: String(pass), pass_limit: '5',
      remaining_passes: String(5 - pass), outcome: 'unchanged', extra: secret
    }
    const entry = {
      action: 'plan_refinement', kind: 'system', author: 'cogitamus',
      seq: 2 * pass, text: secret, head: meta.base_head, meta
    }
    if (applied.includes(pass)) {
      const name = secret + pass
      task(name, deps)
      entry.task_name = name
      swarm.nexum_plan_head = entry.head = 'head' + pass
      Object.assign(meta, {
        outcome: 'applied', task_name: name, task_id: swarm.tasks[name].task_id,
        dependency_count: String(inputs)
      })
    }
    board.entries.push(entry)
  }
  board.total_matching = board.entries.length
  return [{ swarm, outcome: secret }, board]
}

test('hashes raw identifiers including hex and exports only the seven candidate fields', () => {
  const rows = candidates(...fixture())
  assert.deepEqual(rows, [1, 2].map(pass => ({
    kind: 'applied_refinement_v1', goal_id: sha('a'.repeat(64)),
    task_id: sha('id:' + secret + pass), base_head: sha(pass === 1 ? 'base' : 'head1'),
    plan_head: sha('head' + pass), pass, input_count: 2
  })))
  assert.deepEqual(candidates(...fixture([])), [])
  assert.equal(candidates(...fixture([1], 1))[0].input_count, 1)
  assert.equal(candidates(...fixture([1, 2, 3, 4, 5], 8))[4].input_count, 8)
})

test('unchanged passes retain the head, actual pass numbers and applied task order', () => {
  const [status, board] = fixture([2, 5])
  Object.assign(board, { unread_only: false, applied_since_seq: 0 })
  assert.deepEqual(candidates(status, board), [2, 5].map(pass => ({
    kind: 'applied_refinement_v1', goal_id: sha('a'.repeat(64)),
    task_id: sha('id:' + secret + pass), base_head: sha(pass === 2 ? 'base' : 'head2'),
    plan_head: sha('head' + pass), pass, input_count: 2
  })))
  for (const alter of [
    b => { b.entries[1].head = 'other' },
    b => { b.entries[2].head = 'base' },
    b => { b.entries[3].meta.task_name = 'unexpected' },
    b => { b.entries[4].meta.base_head = b.entries[4].head = 'fork' },
    b => { b.entries[5].meta.base_head = 'fork' },
    b => { b.entries.splice(3, 1); b.total_matching-- }
  ]) {
    const changed = structuredClone(board)
    alter(changed)
    assert.throws(() => candidates(status, changed), String(alter))
  }
})

test('only documented stop reasons may terminate an analysis early', () => {
  for (const reason of ['isolated', 'unconfigured', 'cancelled', 'stale', 'unavailable_or_invalid', 'commit_error']) {
    const [status, board] = fixture([1])
    board.entries[2].meta.outcome = reason
    assert.throws(() => candidates(status, board), /non-applied pass/)
    board.entries.length = board.total_matching = 3
    assert.equal(candidates(status, board).length, 1)
  }
  const [status, board] = fixture([])
  board.entries.at(-1).meta.outcome = 'unexpected'
  assert.throws(() => candidates(status, board), /non-applied pass/)
})

test('the bridge requires separate evidence even for accepted tasks', async () => {
  const [candidate] = candidates(...fixture([1]))
  const check = row => run([], Readable.from([JSON.stringify(row)]))
  await assert.rejects(check(candidate), /invalid measured refinement/)
  const measured = await check({
    kind: 'measured_refinement_v1', candidate, independent: true,
    result_hash: sha('result'), evidence_hash: sha('measurement'), outcome: 'false'
  })
  assert.deepEqual(measured, { measured: 1, duplicates: 0, batches: 0, pending: 1 })
})

test('rejects partial boards, mismatched tasks and broken pass histories', () => {
  for (const alter of [
    (s, b) => { b.format = 'compact' },
    (s, b) => { b.truncated = true },
    (s, b) => { delete b.truncated },
    (s, b) => { b.has_more = 0 },
    (s, b) => { b.unread_only = true },
    (s, b) => { b.applied_since_seq = false },
    (s, b) => { b.entries.pop() },
    (s, b) => { b.applied_since_seq = 2 },
    s => { s.board_seq = 1 },
    s => { s.nexum_plan_head = 'later' },
    s => { s.refinement_passes = 6 },
    s => { s.task_order.reverse() },
    (s, b, e) => { e.author = 'worker' },
    (s, b, e) => { e.meta.task_id = 'wrong' },
    (s, b, e) => { e.task_name = 'source0' },
    (s, b, e) => { e.meta.pass = '01' },
    (s, b, e) => { e.meta.dependency_count = '1' },
    (s, b, e) => { e.head = e.meta.base_head },
    (s, b) => { b.entries[2].meta.base_head = 'fork' },
    (s, b) => { b.entries[2].seq = 2 },
    (s, b, e, t) => { t.plan_registered = false },
    (s, b, e, t) => { t.read_only = false },
    (s, b, e, t) => { t.pending_deps[0].task_name = e.task_name }
  ]) {
    const [status, board] = fixture()
    const e = board.entries[1]
    alter(status.swarm, board, e, status.swarm.tasks[e.task_name])
    assert.throws(() => candidates(status, board), String(alter))
  }
  for (const n of [0, 9]) assert.throws(() => candidates(...fixture([1], n)))
})

test('CLI writes JSONL only after checking every pass and never echoes private errors', t => {
  const dir = mkdtempSync(join(tmpdir(), 'refinements-'))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  const statusPath = join(dir, secret + '.json')
  const boardPath = join(dir, 'board.json')
  const run = () => spawnSync(process.execPath, [require.resolve('./candidates.cjs'), statusPath, boardPath],
    { encoding: 'utf8' })
  const [status, board] = fixture()
  writeFileSync(statusPath, JSON.stringify(status))
  writeFileSync(boardPath, JSON.stringify(board))
  const result = run()
  assert.equal(result.status, 0)
  assert.equal(result.stderr, '')
  assert.deepEqual(result.stdout.trim().split('\n').map(JSON.parse), candidates(status, board))
  board.entries[2].meta.task_id = secret
  for (const input of [JSON.stringify(board), secret + '{']) {
    writeFileSync(boardPath, input)
    const failed = run()
    assert.equal(failed.status, 1)
    assert.equal(failed.stdout, '')
    assert.ok(!failed.stderr.includes(secret))
  }
})
