package server

import (
	"bytes"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/engine"
)

func TestServer_EmbeddedSupersededLineageUIContracts(t *testing.T) {
	pluginRoot := t.TempDir()
	dataDir := t.TempDir()
	mgr, err := engine.NewManager(stubLS{}, dataDir)
	if err != nil {
		t.Fatal(err)
	}
	srv := New(Config{
		PluginRoot: pluginRoot,
		DataDir:    dataDir,
		Token:      "lineage-tok",
		LS:         stubLS{},
		Manager:    mgr,
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	fetch := func(path string) string {
		t.Helper()
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatalf("GET %s failed: %v", path, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status=%d, want 200", path, resp.StatusCode)
		}
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		return string(b)
	}

	appJS := fetch("/app.js")
	stylesCSS := fetch("/styles.css")

	for _, want := range []string{
		"computeTaskRecoveryLineage",
		"extractTaskDeps",
		"effectiveTaskBucket",
		"selectAndFocusSwarmTask",
		"g-superseded",
		"Superseded →",
		"Superseded — recovered by",
		"Not blocking progress.",
		"Bypassed — replaced by live recovery lane via",
		"data-jump-task",
		"info-recovery",
		"info-bypassed",
		"pill-superseded",
		"pill-bypassed",
		"is-recovery",
		"is-bypassed",
	} {
		if !strings.Contains(appJS, want) {
			t.Errorf("/app.js missing lineage UI symbol/string %q", want)
		}
	}

	for _, want := range []string{
		"--superseded-hue:",
		"--superseded-fg:",
		"--superseded-tint:",
		"--superseded-border:",
		`.g-node[data-bucket="superseded"]`,
		`.g-node[data-bucket="bypassed"]`,
		`.g-node.is-dense[data-bucket="superseded"]`,
		`.g-node.is-dense[data-bucket="bypassed"]`,
		".g-edge.is-recovery path",
		".g-edge.is-bypassed path",
		".inspector-callout.info-recovery",
		".inspector-callout.info-bypassed",
		".pill-superseded",
		".pill-bypassed",
		".flat-row.is-bypassed",
	} {
		if !strings.Contains(stylesCSS, want) {
			t.Errorf("/styles.css missing lineage UI selector/token %q", want)
		}
	}
}

func TestServer_SupersededLineageJSRuntimeBehavior(t *testing.T) {
	jsBin, jsName := findJSRuntime()
	if jsBin == "" {
		t.Skip("no local JS runtime (node or gjs) found on PATH")
	}

	readAsset := func(name string) []byte {
		t.Helper()
		b, err := fs.ReadFile(embeddedAssets, name)
		if err != nil {
			t.Fatalf("read embedded %s: %v", name, err)
		}
		return b
	}

	// Verify each modified JS module and the full /app.js bundle parse cleanly.
	mod01 := readAsset("assets/js/01_format.js")
	mod04 := readAsset("assets/js/04_graph.js")
	mod05 := readAsset("assets/js/05_swarm.js")
	fullBundle := buildAppJSBundle()

	tmpDir := t.TempDir()
	if jsName == "node" {
		for _, pair := range []struct {
			name string
			data []byte
		}{
			{"01_format.js", mod01},
			{"04_graph.js", mod04},
			{"05_swarm.js", mod05},
			{"app.js", fullBundle},
		} {
			p := filepath.Join(tmpDir, pair.name)
			if err := os.WriteFile(p, pair.data, 0o600); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(jsBin, "--check", p)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("node --check %s failed: %v\n%s", pair.name, err, string(out))
			}
		}
	}

	var script bytes.Buffer
	script.WriteString("globalThis.window = globalThis;\n")
	script.WriteString("function assert(cond, msg) { if (!cond) { throw new Error('ASSERTION FAILED: ' + msg); } }\n")
	// Syntax-check full concatenated bundle via Function constructor (works in both node and gjs).
	bundleFile := filepath.Join(tmpDir, "bundle.js")
	if err := os.WriteFile(bundleFile, fullBundle, 0o600); err != nil {
		t.Fatal(err)
	}
	script.Write(mod01)
	script.WriteByte('\n')
	script.Write(mod04)
	script.WriteByte('\n')
	script.Write(mod05)
	script.WriteByte('\n')
	script.WriteString(`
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
assert(lin1.supersededBy.get('t1')?.name === 't1b', 't1 should be superseded by t1b');
assert(!lin1.supersededBy.has('t1b'), 't1b is not superseded');
assert(lin1.bypassedBy.get('t7')?.supersededTask?.name === 't1', 't7 root superseded should be t1');
assert(lin1.bypassedBy.get('t7')?.recoveryTask?.name === 't1b', 't7 recovery should be t1b');
assert(lin1.bypassedBy.get('t12')?.supersededTask?.name === 't1', 't12 transitively bypassed by t1');
assert(lin1.bypassedBy.get('t12')?.recoveryTask?.name === 't1b', 't12 recovery should be t1b');
assert(lin1.bypassedBy.get('t13')?.supersededTask?.name === 't1', 't13 transitively bypassed by t1');
assert(lin1.bypassedBy.get('t13')?.recoveryTask?.name === 't1b', 't13 recovery should be t1b');
assert(!lin1.bypassedBy.has('t12b'), 't12b depends on live t7b/t8 and must NOT be bypassed');

assert(effectiveTaskBucket(wave2Swarm.tasks.t1, false, lin1) === 'superseded', 't1 bucket is superseded');
assert(effectiveTaskBucket(wave2Swarm.tasks.t1, true, lin1) === 'blocked', 'pending HITL approval overrides superseded');
assert(effectiveTaskBucket(wave2Swarm.tasks.t7, false, lin1) === 'bypassed', 't7 bucket is bypassed');
assert(effectiveTaskBucket(wave2Swarm.tasks.t12, false, lin1) === 'bypassed', 't12 bucket is bypassed');
assert(effectiveTaskBucket(wave2Swarm.tasks.t13, false, lin1) === 'bypassed', 't13 bucket is bypassed');
assert(effectiveTaskBucket(wave2Swarm.tasks.t12b, false, lin1) === 'pending', 't12b bucket remains pending');

const wave2Issues = Object.values(wave2Swarm.tasks).filter((t) =>
  ['failed', 'blocked'].includes(effectiveTaskBucket(t, false, lin1))
);
assert(wave2Issues.length === 0, 'fully recovered Wave-2 topology must report 0 active issues, got ' + wave2Issues.length);

// Scenario 2: Unrecovered incomplete task stays flagged as active issue; mixed downstream dep is NOT bypassed.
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
assert(lin2.supersededBy.get('t1')?.name === 't1b', 't1 superseded by active t1b via depends_on');
assert(!lin2.supersededBy.has('t_unrec'), 'unrecovered incomplete task must NOT be superseded');
assert(effectiveTaskBucket(mixedSwarm.tasks.t_unrec, false, lin2) === 'blocked', 'unrecovered incomplete task stays blocked issue');
assert(!lin2.bypassedBy.has('t_after_unrec'), 'task waiting on unrecovered incomplete must NOT be bypassed');
assert(!lin2.bypassedBy.has('t_mixed'), 'task blocked by both superseded and unrecovered tasks must NOT be bypassed');
assert(!lin2.bypassedBy.has('t_after_mixed'), 'transitive child of mixed task must NOT be bypassed');

const mixedIssues = Object.values(mixedSwarm.tasks).filter((t) =>
  ['failed', 'blocked'].includes(effectiveTaskBucket(t, false, lin2))
);
assert(mixedIssues.length === 1 && mixedIssues[0].name === 't_unrec', 'only t_unrec should count as an issue');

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
assert(lin3.supersededBy.get('p1')?.name === 'p1_acc', 'prefer accepted recovery over reported/active');
assert(lin3.supersededBy.get('p2')?.name === 'p2_rev', 'prefer reviewed recovery over active');
assert(!lin3.supersededBy.has('p3'), 'unclaimed/rejected recovery children must NOT supersede parent');

// Scenario 4: Chained recovery (c0 incomplete -> c1 incomplete -> c2 active) + pinned_deps TaskID resolution.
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
assert(lin4.supersededBy.get('c0')?.name === 'c2', 'c0 transitively superseded by terminal live recovery c2');
assert(lin4.bypassedBy.get('cw')?.supersededTask?.name === 'c0', 'cw bypassed by c0');
assert(lin4.bypassedBy.get('cw')?.recoveryTask?.name === 'c2', 'cw recovery points to c2');
`)

	testScriptPath := filepath.Join(tmpDir, "lineage_test.js")
	if err := os.WriteFile(testScriptPath, script.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(jsBin, testScriptPath)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s lineage JS unit test failed: %v\n%s", jsName, err, string(out))
	}

	// Also syntax-check the full concatenated /app.js bundle under gjs (when node wasn't available).
	if jsName == "gjs" {
		checkPath := filepath.Join(tmpDir, "check_bundle.js")
		checkSrc := "const GLib = imports.gi.GLib;\n" +
			"const [ok, bytes] = GLib.file_get_contents(" + quoteJSString(bundleFile) + ");\n" +
			"if (!ok) throw new Error('failed to read bundle');\n" +
			"const code = new TextDecoder().decode(bytes);\n" +
			"new Function(code);\n"
		if err := os.WriteFile(checkPath, []byte(checkSrc), 0o600); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(jsBin, checkPath)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("gjs syntax check on concatenated /app.js bundle failed: %v\n%s", err, string(out))
		}
	}
}

func findJSRuntime() (string, string) {
	for _, name := range []string{"node", "gjs"} {
		if p, err := exec.LookPath(name); err == nil && p != "" {
			return p, name
		}
	}
	return "", ""
}

func quoteJSString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '\\', '"':
			b.WriteByte('\\')
			b.WriteRune(r)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}
