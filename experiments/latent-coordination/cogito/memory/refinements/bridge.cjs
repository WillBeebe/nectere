// Offline bridge. Only the explicit publish operation writes to Memoria.
'use strict'

const fs = require('node:fs')
const path = require('node:path')
const readline = require('node:readline')
const { createHash } = require('node:crypto')

const labels = ['true', 'false', 'inconclusive']
const digest = s => typeof s === 'string' && /^[a-f0-9]{64}$/.test(s)
const hash = value => createHash('sha256').update(JSON.stringify(value)).digest('hex')
const object = (o, n) => o && typeof o === 'object' && !Array.isArray(o) && Object.keys(o).length === n

function context(pass, inputs) {
  if (!Number.isInteger(pass) || pass < 1 || pass > 5 ||
      !Number.isInteger(inputs) || inputs < 1 || inputs > 8) throw Error('invalid pass or input count')
  return [Math.min(pass, 3) - 1, Math.min(inputs, 3) - 1]
}

function measurement(line) {
  // No allowed string contains a colon. Count all 6 + 7 fields before
  // parsing since JSON.parse silently overwrites repeated property names.
  if (line.length > 2048 || line.split(':').length !== 14) throw Error()
  const row = JSON.parse(line)
  const c = row.candidate
  if (!object(row, 6) || row.kind !== 'measured_refinement_v1' || row.independent !== true ||
      !object(c, 7) || c.kind !== 'applied_refinement_v1' || !labels.includes(row.outcome)) throw Error()
  const ids = [c.goal_id, c.task_id, c.base_head, c.plan_head, row.result_hash, row.evidence_hash]
  if (!ids.every(digest) || new Set(ids).size !== ids.length) throw Error()
  const event = [...context(c.pass, c.input_count), labels.indexOf(row.outcome)]
  return { event, id: hash([...ids, c.pass, c.input_count, row.outcome]),
    keys: [c.task_id, c.goal_id + '/' + c.pass, row.result_hash, row.evidence_hash] }
}

// Replay the entire private append-only ledger. Only fingerprints and full
// batches survive iteration. No partial contribution or journal is written.
async function collect(stream, onBatch) {
  const seen = new Map()
  const batch = []
  let lineNo = 0, duplicates = 0, measured = 0
  for await (const line of readline.createInterface({ input: stream, crlfDelay: Infinity })) {
    lineNo++
    let row
    try { row = measurement(line) } catch { throw Error('invalid measured refinement on line ' + lineNo) }
    const prior = seen.get(row.keys[0])
    if (prior === row.id) { duplicates++; continue }
    if (row.keys.some(k => seen.has(k))) throw Error('conflicting or reused evidence on line ' + lineNo)
    for (const k of row.keys) seen.set(k, row.id)
    batch.push(row)
    if (++measured % 12 === 0) {
      onBatch?.(batch, measured / 12)
      batch.length = 0
    }
  }
  return { measured, duplicates, batches: Math.floor(measured / 12), pending: batch.length }
}

function memoria(root, room) {
  if (!root || !/^refinements-v1-[a-z0-9][a-z0-9_-]{0,47}$/.test(room)) throw Error('expected DIR and refinements-v1-POPULATION')
  if (!process.env.MEMORIA) throw Error('set MEMORIA to a trusted checkout of Memoria')
  return require(path.resolve(process.env.MEMORIA, 'memory.cjs'))
}

async function publish(root, room, stream) {
  const M = memoria(root, room)
  const packets = []
  const result = await collect(stream, (rows, n) => {
    const writer = M.writer(room, 'v1-' + hash([room, n, rows.map(r => r.id)]).slice(0, 60))
    for (const r of rows) writer.observe(...r.event)
    packets.push(writer.finish())
  })

  // Memoria checks the previous digest at commit. Also check the published
  // prefix against the *same* private ledger, so a truncated or regrouped
  // replay cannot turn old observations into new contributions.
  const dir = path.join(root, room)
  const current = path.join(dir, 'current')
  let version = null, previous = 0
  if (fs.existsSync(current)) {
    version = fs.readFileSync(current, 'utf8')
    previous = M.reader(root, room, version).writers
    const expected = packets.slice(0, previous).map(p => p.id).sort()
    const snapshot = JSON.parse(fs.readFileSync(path.join(dir, version + '.json'), 'utf8'))
    if (previous > packets.length || hash(expected) !== snapshot.registry) throw Error('published prefix differs from input')
  }
  const fresh = packets.slice(previous)
  if (fresh.length) version = M.publish(root, room, fresh, version)
  return { ...result, room, version, published: fresh.length }
}

function forecast(root, room, version, pass, inputs) {
  const M = memoria(root, room)
  if (!digest(version)) throw Error('a pinned version is required')
  const { counts, probs, pick } = M.reader(root, room, version).query(...context(pass, inputs))
  const unique = counts.filter(n => n === Math.max(...counts)).length === 1
  return { kind: 'refinement_forecast_v1', room, version, pass, input_count: inputs, labels,
    counts, probabilities: probs, evidence: counts.reduce((a, b) => a + b),
    prediction: unique ? labels[pick] : null }
}

async function run(args, stream) {
  const [op = 'check', root, room, version, pass, inputs] = args
  if (op === 'check' && args.length <= 1) return collect(stream)
  if (op === 'publish' && args.length === 3) return publish(root, room, stream)
  if (op === 'forecast' && args.length === 6) return forecast(root, room, version, Number(pass), Number(inputs))
  throw Error('use check | publish DIR ROOM | forecast DIR ROOM VERSION PASS INPUT_COUNT')
}

module.exports = { run }
if (require.main === module) {
  run(process.argv.slice(2), process.stdin).then(result => console.log(JSON.stringify(result)))
    .catch(err => { console.error(err.message); process.exitCode = 1 })
}
