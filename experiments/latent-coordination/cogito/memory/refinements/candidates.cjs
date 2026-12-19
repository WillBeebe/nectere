// Offline consistency check only. An applied revision says nothing about
// execution or quality. Signature verification and measurement are separate.
'use strict'

const { createHash } = require('node:crypto')
const { readFileSync } = require('node:fs')

const id = s => typeof s === 'string' && s.trim().length > 0
const hash = s => createHash('sha256').update(s, 'utf8').digest('hex')
const stops = new Set(['isolated', 'unconfigured', 'cancelled', 'stale', 'unavailable_or_invalid', 'commit_error'])

function candidates(status, board) {
  // GET /api/swarms/{id} and /board, or the corresponding full MCP
  // structuredContent. A compact board omits the signed task reference.
  const s = status?.swarm
  const limit = s?.refinement_passes
  if (!id(s?.swarm_id) || s.planner !== 'cogitamus' || s.refine_plan !== true ||
      !Number.isInteger(limit) || limit < 1 || limit > 5 ||
      !id(s.nexum_goal_id) || !id(s.nexum_plan_head) ||
      !s.tasks || !Array.isArray(s.task_order) || !Number.isSafeInteger(s.board_seq)) {
    throw Error('expected full refinement snapshot')
  }
  // HTTP omits default cursor fields, MCP includes them. Both always
  // provide boolean has_more and truncated.
  if (board?.format !== 'full' || !Array.isArray(board.entries) ||
      board.has_more !== false || board.truncated !== false ||
      (board.unread_only !== undefined && board.unread_only !== false) ||
      (board.applied_since_seq !== undefined && board.applied_since_seq !== 0) ||
      board.total_matching !== board.entries.length || !Number.isSafeInteger(board.head_seq) ||
      board.head_seq > s.board_seq || (board.swarm_id && board.swarm_id !== s.swarm_id)) {
    throw Error('expected full board from the same swarm')
  }

  const passes = board.entries.filter(e => e.action === 'plan_refinement' &&
    e.kind === 'system' && e.author === 'cogitamus')
  const applied = passes.filter(e => e.meta?.outcome === 'applied').length
  // Each applied pass appends exactly one task. Match the same ordered
  // suffix so a pre-existing task cannot be substituted for the new one.
  const order = new Map(s.task_order.map((name, i) => [name, i]))
  if (order.size !== s.task_order.length || order.size !== Object.keys(s.tasks).length ||
      passes.length > limit) throw Error('invalid task order or pass count')

  const seen = new Set([s.nexum_goal_id])
  const rows = []
  let head, seq = 0
  for (const [i, entry] of passes.entries()) {
    const m = entry.meta
    const pass = i + 1
    if (!Number.isSafeInteger(entry.seq) || entry.seq <= seq || entry.seq > board.head_seq ||
        m?.pass !== String(pass) || m.pass_limit !== String(limit) ||
        m.remaining_passes !== String(limit - pass) || !id(m.base_head) ||
        m.base_head === s.nexum_goal_id || (i && m.base_head !== head)) throw Error('invalid pass chain')
    seq = entry.seq
    if (!i) seen.add(m.base_head)
    head = entry.head
    if (m.outcome !== 'applied') {
      if (head !== m.base_head || entry.task_name !== undefined || m.task_id !== undefined ||
          m.task_name !== undefined || m.dependency_count !== undefined ||
          (m.outcome !== 'unchanged' && !(stops.has(m.outcome) && pass === passes.length))) {
        throw Error('invalid non-applied pass')
      }
      continue
    }
    if (!id(head) || !id(m.task_id) || seen.has(head) || seen.has(m.task_id) ||
        head === m.task_id) throw Error('invalid revision identifiers')
    seen.add(head)
    seen.add(m.task_id)

    const name = entry.task_name
    // Unchanged passes advance the pass number but consume no task.
    const index = order.size - applied + rows.length
    const task = id(name) && Object.hasOwn(s.tasks, name) && s.tasks[name]
    if (order.get(name) !== index || m.task_name !== name || task?.name !== name ||
        task.task_id !== m.task_id || task.plan_registered !== true || task.read_only !== true ||
        !Array.isArray(task.pending_deps)) throw Error('applied task does not match snapshot')
    const deps = task.pending_deps.map(d => d.task_name)
    if (deps.length < 1 || deps.length > 8 || m.dependency_count !== String(deps.length) ||
        new Set(deps).size !== deps.length ||
        !deps.every(n => order.get(n) < index && s.tasks[n]?.plan_registered === true)) {
      throw Error('invalid task dependencies')
    }
    rows.push({
      kind: 'applied_refinement_v1', goal_id: hash(s.nexum_goal_id), task_id: hash(m.task_id),
      base_head: hash(m.base_head), plan_head: hash(head), pass, input_count: deps.length
    })
  }
  if (passes.length && head !== s.nexum_plan_head) throw Error('stale plan head')
  return rows
}

module.exports = { candidates }
if (require.main === module) {
  if (process.argv.length !== 4) {
    console.error('usage: node candidates.cjs status.json board.json')
    process.exitCode = 1
  } else {
    try {
      const read = path => JSON.parse(readFileSync(path, 'utf8'))
      const rows = candidates(read(process.argv[2]), read(process.argv[3]))
      for (const row of rows) console.log(JSON.stringify(row))
    } catch {
      // Parsing and filesystem errors may contain source excerpts or private paths.
      console.error('Cannot export refinements. Check the full board and matching swarm snapshot.')
      process.exitCode = 1
    }
  }
}
