'use strict'
const assert = require('node:assert/strict')
const fs = require('node:fs')
const {create,play,view} = require('./positions.cjs')
const practice = require('./build/practice.cjs')
function material(g) {
  let v = 0
  for (let i=0;i<64;i++) {
    const p = g.piece(i)
    v += Math.sign(p) * (Math.abs(p) === 2 ? 7 : 4)
  }
  return v
}
// Use the full game engine as an independent reference for every branch.
function search(g, depth) {
  if (!depth || g.result() === 3) return material(g)
  if (g.result()) return material(g)+400*g.result()
  const side = g.toMove()
  let best = -Infinity
  g.remember(depth)
  for (let k=0;k<g.options();k++) {
    play(g,g.moveAt(k))
    best = Math.max(best,side*search(g,depth-1))
    g.recall(depth)
  }
  return side*best
}
const learner = practice()
const vector = p => Array.from({length:48},(_,i)=>p.coefficient(i))
const board = p => Array.from({length:64},(_,i)=>p.piece(i))
const stats = {games:0,checked:0,changed:0,lessons:0,win:0,draw:0,loss:0,cap:0}
for(let n=0;n<48;n++) {
  const side = n%2 ? -1 : 1
  const g = create()
  const old = learner.examples()
  learner.begin(1,-side)
  const before = vector(learner)
  assert.equal(learner.usedExamples(),old)
  const fresh = practice()
  fresh.begin(1,-side)
  let diverged = false
  let steps = 0
  while(!g.result() && steps++ < 300) {
    if (side === g.toMove()) {
      // A fresh spectator replays the same actual history up to this choice.
      if (n < 6 && g.position() < 65) {
        for (let k=0;k<g.options();k++) {
          const m = g.moveAt(k)
          const value = learner.explore(m)
          assert.deepEqual(board(learner),board(g))
          const base = material(g)
          g.remember(3)
          play(g,m)
          const correct = side*(search(g,2)-base)
          g.recall(3)
          assert.ok(value === correct, JSON.stringify({n,steps,m,value,correct,key:view(g)}))
          stats.checked++
        }
      }
      assert.equal(learner.bot(),1)
      const pos = board(learner)
      const code = Array.from({length:g.options()},(_,k)=>g.moveAt(k)).find(m=>{
        g.remember(0)
        play(g,m)
        const yes = board(g).every((p,i)=>p===pos[i])
        g.recall(0)
        return yes
      })
      assert.ok(code !== undefined)
      play(g,code)
      // Match a clone until it first diverges from the learner in this game.
      if (!diverged) {
        assert.equal(fresh.bot(),1)
        if (board(fresh).some((p,i)=>p!==pos[i])) {
          stats.changed++
          diverged = true
        }
      }
    } else {
      // Vary the early replies deterministically.
      if (steps < 14) play(g,g.moveAt((n*13+steps*17)%g.options()))
      else assert.equal(g.playBoth(),1)
      play(learner,g.previous())
      if (!diverged) play(fresh,g.previous())
    }
    assert.deepEqual(board(learner),board(g))
    assert.deepEqual(vector(learner),before)
  }
  stats.games++
  stats[g.result() === side ? 'win' : g.result()===3 ? 'draw' : g.result() ? 'loss' : 'cap']++
}
stats.lessons = learner.examples()
assert.ok(stats.lessons>0 && stats.changed>0 && vector(learner).some(v=>v!==0))
assert.equal(practice().examples(),0)
console.log(stats)
fs.writeFileSync('build/practice.json',JSON.stringify(stats,null,2)+'\n')
