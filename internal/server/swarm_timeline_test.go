package server

import "testing"

func TestSwarmTimeline(t *testing.T) {
	runJSHarness(t, "swarm_timeline", []string{"assets/js/01_listen.js", "assets/js/05_swarm_timeline.js"}, false, "", `
const { build } = window.__nectere.swarmTimeline;
const start = Date.parse('2026-12-17T10:00:00Z');
const time = ms => new Date(start + ms).toISOString();
const swarm = {
  swarm_id: 'sw', status: 'completed', created_at: time(0), updated_at: time(100), task_order: ['b', 'a', 'b'],
  tasks: {
    a: { name: 'a', assignee: 'worker', status: 'accepted',
         created_at: time(1), first_ready_at: time(1), claimed_at: time(5), reported_at: time(10),
         reviews: [{ timestamp: time(15), assessment: 'secret' }, { timestamp: time(15), dissent: true }],
         phase_entered_at: time(20), updated_at: time(99), report_summary: 'secret' },
    b: { name: 'b', status: 'rejected', claimed_at: time(5), phase_entered_at: time(5) },
    c: { name: 'c', status: 'cancelled', phase_entered_at: time(73),
         lifecycle_receipt: { swarm_id: 'sw', task_name: 'c', to_status: 'cancelled', timestamp: time(72), reason:'secret' } },
  },
};
const input = JSON.stringify(swarm);
const result = build(swarm);
assert(JSON.stringify(swarm) === input, 'playback never mutates the authoritative snapshot');
assert(result.start === start && result.end === start + 100 && !result.partial, 'recorded bounds');
assert(result.nodes.map(n => n.id).join() === 'b,a,c' && result.nodes[1].agent === 'worker', 'preserve plan order and missing tasks');
const order = result.events.map(e => [e.id, e.kind, e.at - start].join('/'));
assert(order.join() === 'a/waiting/1,b/running/5,b/failed/5,a/running/5,a/waiting/10,a/waiting/15,a/waiting/15,a/completed/20,c/cancelled/72',
  'tied starts and distinct completion sources ' + order);
assert(result.events[6].label === 'Dissent' && !JSON.stringify(result).includes('secret'), 'public milestones only');
assert(new Set(result.events.map(e => e.key)).size === order.length, 'unique keys for simultaneous observations');

const live = { status: 'active', created_at: time(0), tasks: {
  t: { status: 'active', claimed_at: time(1), phase_entered_at: time(1) },
}};
const first = build(live);
assert(first.events.length === 1 && first.end === 0, 'active phase does not duplicate its claim');
Object.assign(live.tasks.t, {status:'reported', reported_at:time(12), phase_entered_at:time(12)});
const report = build(live);
assert(report.events.length === 2 && report.events[0].key === first.events[0].key, 'stable keys across live refresh');
Object.assign(live.tasks.t, {status:'active', reported_at:null, phase_entered_at:time(17), generation:2});
const retry = build(live);
assert(retry.partial && retry.events.length === 2 && retry.events[1].at === start + 17, 'retry marks lost attempt history');

const older = {status:'completed', tasks:{
  bad: {status:'accepted', created_at:'0001-01-01T00:00:00Z', phase_entered_at:'bad'},
  x: {status:'accepted', updated_at:time(10), phase_durations_ms:{active:4}},
  y: {status:'skipped', phase_entered_at:time(5), lifecycle_receipt:{task_name:'x', to_status:'skipped', timestamp:time(1)}},
  z: {status:'blocked', phase_entered_at:time(3), claimed_at:time(6)},
}};
const fallback = build(older);
assert(fallback.partial && fallback.start === start + 5 && fallback.end === start + 10, 'missing bounds and stale receipt');
assert(fallback.events.map(e => e.kind).join() === 'skipped,running,completed', 'no invented times or reverse intervals');
older.tasks.x.updated_at = time(20);
assert(build(older).events[2].key === fallback.events[2].key, 'moving observation time is not a new completion');

const board = [
  {seq:1, timestamp:time(2), text:'secret', meta:{fari_op:'task_create', fari_root:'secret', fari_sender:'secret'}},
  {seq:2, timestamp:time(3), meta:{fari_op:'task_create', fari_root:'secret'}},
  {seq:3, timestamp:time(4), action:'post', meta:{fari_root:'other-secret'}},
  {seq:4, timestamp:time(5), action:'post', text:'secret'},
];
const seen = build({created_at:time(0), board_seq:4}, board);
assert(!seen.partial && seen.nodes.length === 1 && seen.nodes[0].kind === 'fari', 'one delivery lane');
assert(seen.events.map(e => e.op).join() === 'task_create,board_post', 'batch receipt counted once, chat root recognized');
assert(seen.events.every(e => e.kind === 'fari' && e.id === seen.nodes[0].id), 'delivery lane id');
assert(!JSON.stringify(seen).includes('secret'), 'no messages or raw receipt material');
const shared = [1, 2].map(seq => ({seq, timestamp:time(seq), meta:{fari_op:'task_create', fari_root:'a'.repeat(64)}}));
const full = build(live, shared).events.find(e => e.op);
const trimmed = build(live, shared.slice(1)).events.find(e => e.op);
assert(full.key === trimmed.key, 'one delivery stays stable as its oldest board row expires');
board.push({seq:5, timestamp:time(6), meta:{fari_op:'unknown secret'}},
           {seq:6, timestamp:time(7), meta:{fari_op:'constructor'}});
const tail = build({created_at:time(0), board_seq:10}, board);
assert(tail.partial && tail.events.length === 2 && !JSON.stringify(tail).includes('secret'), 'only known public operations');
assert(build({created_at:time(0), board_seq:5}, board.slice(0, 4)).partial, 'truncated board marked partial');

const manyTasks = {};
for (let i = 0; i < 2200; i++) {
  manyTasks['m' + i] = { status: 'accepted', created_at: time(i), phase_entered_at: time(i + 1) };
}
const large = build({ status: 'completed', created_at: time(0), updated_at: time(3000), tasks: manyTasks });
assert(large.nodes.length === 2200 && large.events.length === 4400 && large.end === start + 3000, 'bounded epoch memo handles >2048 unique timestamps');
`)
}
