// Independent verification in Fari, with fresh instances sharing one snapshot.
'use strict'
const {create, view, play, score} = require('./positions.cjs')
const snapshot = require('./snapshot.cjs')
const fs = require('node:fs')
const assert = require('node:assert/strict')
const policy = snapshot(process.argv[2])
function open(row) {
  const g = create()
  policy.install(g)
  for (const m of row.path) play(g,m)
  assert.equal(view(g),row.key)
  assert.equal(g.toMove(),row.side)
  return g
}
const scores = {}
for (const split of ['dev','test']) {
  const {rows} = JSON.parse(fs.readFileSync('build/'+split+'.json'))
  scores[split] = rows.map(r => {
    const g = open(r)
    assert.deepEqual(r.pair.map(m => score(g,m,5)), r.scores)
    assert.deepEqual(r.pair.map(m => score(g,m,4)), r.teacher)
    g.loadModel()
    const ember = r.pair.map(m => g.assess(Math.floor(m / 64), m % 64, g.toMove()))
    const raw = r.pair.map(m => g.trial(Math.floor(m / 64), m % 64, g.toMove()))
    return {prior:r.pair.map(m => g.prior(m)), ember, raw}
  })
}
fs.writeFileSync('build/fari.json', JSON.stringify(scores)+'\n')
const test = JSON.parse(fs.readFileSync('build/test.json')).rows
const actors = Array.from({length:1024}, (_, i) => open(test[i%test.length]))
for (const [i,g] of actors.entries()) {
  const k = i%test.length
  const row = test[k]
  assert.deepEqual(row.pair.map(m => g.prior(m)),scores.test[k].prior)
  play(g,row.pair[i % 2])
}
assert.equal(actors.length,1024)
console.log('Verified',actors.length,'independent readers of',policy.meta.sha256)
