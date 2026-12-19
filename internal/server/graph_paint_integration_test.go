package server

import (
	"os/exec"
	"testing"
)

func TestGraphPaintBrowserActivation(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node unavailable")
	}
	script := `
const fs = require('fs'), vm = require('vm'), assert = require('assert');
const src = fs.readFileSync('assets/js/07_boot.js', 'utf8');
const start = src.indexOf('  // Per-page measurements');
const end = src.indexOf('  const applyCachedUIScaleAtBoot', start);
assert(start >= 0 && end > start);
let now = 10, listener, select, sent = [];
const N = {store: {getState: () => ({selection: {selectedSwarmId: null}}),
  subscribe: (_, fn) => select = fn}, api: {postJson: (path, body) => {
    sent.push({path, body}); return Promise.resolve();
  }}};
const root = {performance: {now: () => now}, addEventListener: (_, fn) => listener = fn};
const document = {hidden: false, documentElement: {getAttribute: () => null},
  getElementById: () => ({getClientRects: () => [1]})};
vm.runInNewContext(src.slice(start, end), {N, root, document, deepLinkSwarmId: 'a'});
const paint = (id, kind) => listener({detail: {swarmId: id, kind}});
select('a'); paint('a', 'provisional'); paint('a', 'provisional');
document.hidden = true; paint('a', 'authoritative'); document.hidden = false;
assert.equal(sent.length, 1); assert.equal(sent[0].path, '/api/telemetry/graph-paint');
assert.equal(sent[0].body.swarm_id, 'a'); assert.equal(sent[0].body.origin, 'navigation');
assert.equal(sent[0].body.milliseconds, 10);
now = 15; paint('a', 'authoritative'); assert.equal(sent.length, 2);
now = 20; select('b'); now = 25; paint('a', 'authoritative'); paint('b', 'authoritative');
assert.equal(sent.length, 3); assert.equal(sent[2].body.swarm_id, 'b');
assert.equal(sent[2].body.origin, 'selection'); assert.equal(sent[2].body.milliseconds, 5);
assert.equal(N.graphPaintTelemetry.authoritative.count, 2);
`
	cmd := exec.Command(node, "-e", script)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("collector integration: %v\n%s", err, out)
	}
}
