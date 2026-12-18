package server

import (
	"os/exec"
	"testing"
)

func TestAuroraBackdropSpectrum(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node unavailable")
	}
	script := `const fs = require('fs'), vm = require('vm'), assert = require('assert');
const text = fs.readFileSync('assets/aurora.css', 'utf8');
const colors = {};
for (const [, key, value] of text.matchAll(/(--graph-[a-z]+-(?:primary|secondary|core)):\s*(#[0-9a-f]{6});/g)) {
  colors[key] = value;
}
const html = {dataset:{theme:'aurora'}};
let reads = 0;
const window = {
  document:{documentElement:html},
  getComputedStyle:() => { reads++; return {getPropertyValue:key => colors[key] || ''}; },
  __nectere:{_graphInternals:{normalizeGraphBgTheme:x=>x}},
};
vm.runInNewContext(fs.readFileSync('assets/js/04_graph_atlas.js','utf8'), {window});
const {resolveElementSpectrum:resolve, LA_THEMES} = window.__nectere._graphInternals;
for (const [name, {elKey}] of Object.entries(LA_THEMES)) {
  if (!elKey) continue;
  const got = resolve(name);
  assert(got && got.length === 3);
  for (let i = 0; i < 3; i++) {
    const hex = colors['--graph-' + elKey + '-' + ['primary','secondary','core'][i]];
    assert(hex, name);
    for (let c = 0; c < 3; c++) {
      assert(Math.abs(got[i][c] - parseInt(hex.slice(1+2*c, 3+2*c),16) / 255) < 1e-9);
    }
  }
}
assert.strictEqual(resolve('off'),null);
const auroraCore = resolve('krypton')[2].join(',');
html.dataset.theme='classic'; const before=reads; const classicCore=resolve('krypton')[2].join(',');
assert.strictEqual(reads,before); assert.notStrictEqual(auroraCore,classicCore); assert.strictEqual(resolve('off'),null);
`
	cmd := exec.Command(node, "-e", script)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("spectrum mapping: %v\n%s", err, output)
	}
}
