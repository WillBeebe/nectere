'use strict'
const fs = require('node:fs')
const crypto = require('node:crypto')
const path = require('node:path')
const sha = bytes => crypto.createHash('sha256').update(bytes).digest('hex')
function snapshot(dir = 'build/library') {
  const meta = JSON.parse(fs.readFileSync(path.join(dir, 'current.json')))
  if (meta.schema !== 'ember-48-64-32-v1' || meta.encoder !== sha(fs.readFileSync('policy.fari')) ||
      !/^[a-f0-9]{64}$/.test(meta.sha256)) throw Error('incompatible snapshot')
  const bytes = fs.readFileSync(path.join(dir, meta.sha256 + '.f32'))
  if (bytes.length !== 5249 * 4 || sha(bytes) !== meta.sha256) throw Error('invalid snapshot')
  const weights = Array.from({length:5249}, (_, i) => bytes.readFloatLE(i*4))
  if (!weights.every(Number.isFinite)) throw Error('invalid weight')
  return Object.freeze({meta, weights:Object.freeze(weights), install(g) {
    weights.forEach((w, i) => g.install(i, w))
  }})
}
module.exports = snapshot
