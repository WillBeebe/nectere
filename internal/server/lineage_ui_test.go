package server

import (
	"testing"

	"github.com/WillBeebe/nectere/internal/engine"
)

func TestServer_EmbeddedSupersededLineageUIContracts(t *testing.T) {
	h := newServerTestHarness(t, false, func(c *Config) {
		c.Token = "lineage-tok"
		mgr, err := engine.NewManager(c.LS, c.DataDir)
		if err != nil {
			t.Fatal(err)
		}
		c.Manager = mgr
	})
	ts := mustLiveServer(t, h.Handler)

	assertContainsAll(t, "/app.js", fetchLiveText(t, ts.URL, "/app.js"),
		"computeTaskRecoveryLineage", "extractTaskDeps", "effectiveTaskBucket", "selectAndFocusSwarmTask",
		"g-superseded", "Superseded →", "Superseded — recovered by", "Not blocking progress.",
		"Bypassed — replaced by live recovery lane via", "data-jump-task",
		"info-recovery", "info-bypassed", "pill-superseded", "pill-bypassed", "is-recovery", "is-bypassed",
	)
	assertContainsAll(t, "/styles.css", fetchLiveText(t, ts.URL, "/styles.css"),
		"--superseded-hue:", "--superseded-fg:", "--superseded-tint:", "--superseded-border:",
		`.g-node[data-bucket="superseded"]`, `.g-node[data-bucket="bypassed"]`,
		`.g-node.is-dense[data-bucket="superseded"]`, `.g-node.is-dense[data-bucket="bypassed"]`,
		".g-edge.is-recovery path", ".g-edge.is-bypassed path",
		".inspector-callout.info-recovery", ".inspector-callout.info-bypassed",
		".pill-superseded", ".pill-bypassed", ".flat-row.is-bypassed",
	)
}

func TestServer_SupersededLineageJSRuntimeBehavior(t *testing.T) {
	runJSHarness(t, "lineage_test",
		[]string{"assets/js/00_store.js", "assets/js/01_format.js", "assets/js/04_graph.js", "assets/js/05_swarm.js"},
		true, "", `
const { computeTaskRecoveryLineage, extractTaskDeps } = window.__nectere.graph;
const { effectiveTaskBucket } = window.__nectere.swarm;
assert(typeof computeTaskRecoveryLineage === 'function', 'computeTaskRecoveryLineage exported');
assert(typeof extractTaskDeps === 'function', 'extractTaskDeps exported');
assert(typeof effectiveTaskBucket === 'function', 'effectiveTaskBucket exported');

// Scenario 1: Realistic Wave-2 topology (t1 incomplete -> t1b accepted; t7 -> t12 -> t13 bypassed; t12b live).
const wave2Swarm = {
  task_order: ['t1', 't2', 't1b', 't7', 't7b', 't8', 't12', 't12b', 't13'],
  tasks: {
    t1:   { name: 't1',   status: 'incomplete', assignee: 'agents-dev', task_id: 'tid-1' },
    t2:   { name: 't2',   status: 'accepted',   assignee: 'nx4-dev',    task_id: 'tid-2' },
    t1b:  { name: 't1b',  status: 'accepted',   assignee: 'nx3-dev',    pending_deps: [{ task_name: 't1', outcome: 'incomplete' }] },
    t7:   { name: 't7',   status: 'waiting_deps', pending_deps: [{ task_name: 't1', outcome: 'accepted' }, { task_name: 't2', outcome: 'accepted' }] },
    t7b:  { name: 't7b',  status: 'active',     assignee: 'nx13-wire',  pending_deps: [{ task_name: 't1b', outcome: 'accepted' }, { task_name: 't2', outcome: 'accepted' }] },
    t8:   { name: 't8',   status: 'active',     assignee: 'nx2-wire' },
    t12:  { name: 't12',  status: 'waiting_deps', pending_deps: [{ task_name: 't7', outcome: 'accepted' }, { task_name: 't8', outcome: 'accepted' }] },
    t12b: { name: 't12b', status: 'waiting_deps', pending_deps: [{ task_name: 't7b', outcome: 'accepted' }, { task_name: 't8', outcome: 'accepted' }] },
    t13:  { name: 't13',  status: 'waiting_deps', pending_deps: [{ task_name: 't12' }] },
  },
};
const lin1 = computeTaskRecoveryLineage(wave2Swarm);
assert(lin1.supersededBy.get('t1')?.name === 't1b', 't1 superseded by t1b');
assert(!lin1.supersededBy.has('t1b'), 't1b is not superseded');
for (const k of ['t7', 't12', 't13']) {
  assert(lin1.bypassedBy.get(k)?.supersededTask?.name === 't1', k + ' bypassed by t1');
  assert(lin1.bypassedBy.get(k)?.recoveryTask?.name === 't1b', k + ' recovery is t1b');
  assert(effectiveTaskBucket(wave2Swarm.tasks[k], false, lin1) === 'bypassed', k + ' bucket is bypassed');
}
assert(!lin1.bypassedBy.has('t12b'), 't12b live and not bypassed');
assert(effectiveTaskBucket(wave2Swarm.tasks.t1, false, lin1) === 'superseded', 't1 bucket superseded');
assert(effectiveTaskBucket(wave2Swarm.tasks.t1, true, lin1) === 'blocked', 'pending HITL overrides superseded');
assert(effectiveTaskBucket(wave2Swarm.tasks.t12b, false, lin1) === 'pending', 't12b bucket pending');
assert(Object.values(wave2Swarm.tasks).filter((t) => ['failed', 'blocked'].includes(effectiveTaskBucket(t, false, lin1))).length === 0, 'Wave-2 0 issues');

// Scenario 2: Unrecovered incomplete stays blocked; mixed downstream dep NOT bypassed.
const mixedSwarm = {
  tasks: {
    t1:            { name: 't1', status: 'incomplete' },
    t1b:           { name: 't1b', status: 'active', depends_on: [{ task_name: 't1', outcome: 'incomplete' }] },
    t_unrec:       { name: 't_unrec', status: 'incomplete' },
    t_after_unrec: { name: 't_after_unrec', status: 'waiting_deps', depends_on: [{ task_name: 't_unrec', outcome: 'accepted' }] },
    t_mixed:       { name: 't_mixed', status: 'waiting_deps', depends_on: [{ task_name: 't1', outcome: 'accepted' }, { task_name: 't_unrec', outcome: 'accepted' }] },
    t_after_mixed: { name: 't_after_mixed', status: 'waiting_deps', depends_on: ['t_mixed'] },
  },
};
const lin2 = computeTaskRecoveryLineage(mixedSwarm);
assert(lin2.supersededBy.get('t1')?.name === 't1b', 't1 superseded via depends_on');
assert(!lin2.supersededBy.has('t_unrec'), 'unrecovered incomplete not superseded');
assert(effectiveTaskBucket(mixedSwarm.tasks.t_unrec, false, lin2) === 'blocked', 't_unrec stays blocked');
for (const k of ['t_after_unrec', 't_mixed', 't_after_mixed']) assert(!lin2.bypassedBy.has(k), k + ' must NOT be bypassed');
const mixedIssues = Object.values(mixedSwarm.tasks).filter((t) => ['failed', 'blocked'].includes(effectiveTaskBucket(t, false, lin2)));
assert(mixedIssues.length === 1 && mixedIssues[0].name === 't_unrec', 'only t_unrec counts as issue');

// Scenario 3: Recovery preference order (accepted > reviewed > reported > active) & ignoring unclaimed/rejected.
const prioSwarm = {
  tasks: {
    p1:     { name: 'p1', status: 'incomplete' },
    p1_act: { name: 'p1_act', status: 'active',   pending_deps: [{ task_name: 'p1', outcome: 'incomplete' }] },
    p1_rep: { name: 'p1_rep', status: 'reported', pending_deps: [{ task_name: 'p1', outcome: 'incomplete' }] },
    p1_acc: { name: 'p1_acc', status: 'accepted', pending_deps: [{ task_name: 'p1', outcome: 'incomplete' }] },
    p2:     { name: 'p2', status: 'incomplete' },
    p2_act: { name: 'p2_act', status: 'active',   pending_deps: [{ task_name: 'p2', outcome: 'incomplete' }] },
    p2_rev: { name: 'p2_rev', status: 'reviewed', pending_deps: [{ task_name: 'p2', outcome: 'incomplete' }] },
    p3:     { name: 'p3', status: 'incomplete' },
    p3_unc: { name: 'p3_unc', status: 'unclaimed', pending_deps: [{ task_name: 'p3', outcome: 'incomplete' }] },
    p3_rej: { name: 'p3_rej', status: 'rejected',  pending_deps: [{ task_name: 'p3', outcome: 'incomplete' }] },
  },
};
const lin3 = computeTaskRecoveryLineage(prioSwarm);
assert(lin3.supersededBy.get('p1')?.name === 'p1_acc', 'prefer accepted recovery');
assert(lin3.supersededBy.get('p2')?.name === 'p2_rev', 'prefer reviewed recovery');
assert(!lin3.supersededBy.has('p3'), 'unclaimed/rejected must NOT supersede');

// Scenario 4: Chained recovery + pinned_deps TaskID resolution.
const chainSwarm = {
  tasks: {
    c0: { name: 'c0', task_id: 'cid-0', status: 'incomplete' },
    c1: { name: 'c1', task_id: 'cid-1', status: 'incomplete', pinned_deps: [{ TaskID: 'cid-0', Input: 'alias0', Outcome: 'incomplete' }] },
    c2: { name: 'c2', task_id: 'cid-2', status: 'active',     pinned_deps: [{ TaskID: 'cid-1', Input: 'alias1', Outcome: 'incomplete' }] },
    cw: { name: 'cw', status: 'waiting_deps', pinned_deps: [{ TaskID: 'cid-0', Input: 'alias0', Outcome: 'accepted' }] },
  },
};
const lin4 = computeTaskRecoveryLineage(chainSwarm);
assert(lin4.supersededBy.get('c1')?.name === 'c2', 'c1 superseded by c2');
assert(lin4.supersededBy.get('c0')?.name === 'c2', 'c0 transitively superseded by c2');
assert(lin4.bypassedBy.get('cw')?.supersededTask?.name === 'c0', 'cw bypassed by c0');
assert(lin4.bypassedBy.get('cw')?.recoveryTask?.name === 'c2', 'cw recovery is c2');
`)
}
