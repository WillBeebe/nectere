package engine

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestRunEvidenceRestartResumeAndIsolation(t *testing.T) {
	ls := newMockLS()
	ls.failFirstAttempt = true
	m, _ := newTestEngineMgr(t, ls, false)
	first := runTestYAML(t, m, `
name: replay
inputs:
  text: {required: true}
nodes:
  - {id: build, prompt: "secret-prompt {{inputs.text}}", model: "Gemini Pro", on_failure: fail_fast}
`, map[string]string{"text": "secret-input"})
	if first.Status != RunStatusFailed {
		t.Fatalf("expected a failed attempt: %s", first.Status)
	}
	verified := func(m *Manager) *PlaybackEvidence {
		t.Helper()
		r, ok := m.PlaybackRun(first.RunID)
		if !ok || r.Evidence == nil || !r.Evidence.Verified || r.Evidence.Partial || len(r.Evidence.Checkpoints) < 3 || len(r.Evidence.Root) != 64 || len(r.Evidence.Config) != 64 {
			t.Fatalf("missing verified evidence: %+v", r)
		}
		b, err := json.Marshal(r)
		if err != nil || strings.Contains(string(b), "secret-") || strings.Contains(string(b), "Gemini Pro") {
			t.Fatalf("unsafe playback projection")
		}
		return r.Evidence
	}
	old := verified(m)
	want := old.Root
	old.Checkpoints[0].Changed[0] = "mutated"
	first.Evidence.Checkpoints[0].Updates[0].Status = "mutated"
	first.Pipeline.Nodes[0].Prompt = "mutated"
	if verified(m).Root != want {
		t.Fatal("copy mutation changed live history")
	}
	restart, err := NewManager(newMockLS(), m.dataDir)
	if err != nil {
		t.Fatal(err)
	}
	if verified(restart).Root != want {
		t.Fatal("checkpoint root changed across restart")
	}
	if _, err := restart.ResumeRun(t.Context(), first.RunID); err != nil {
		t.Fatal(err)
	}
	restart.WaitAll()
	next := verified(restart)
	if len(next.Checkpoints) <= len(old.Checkpoints) || next.Checkpoints[len(old.Checkpoints)-1].Hash != want || next.Root == want {
		t.Fatal("resume lost the verified prefix")
	}
	got := next.Checkpoints[len(next.Checkpoints)-1]
	if got.Status != RunStatusCompleted || got.Hash != next.Root {
		t.Fatal("missing terminal state")
	}
}

func TestRunEvidenceTampering(t *testing.T) {
	m, _ := newTestEngineMgr(t, newMockLS(), false)
	st := runTestYAML(t, m, recoveryPipeline, nil)
	tip := len(st.Evidence.Checkpoints)
	for _, tc := range []struct {
		name      string
		invalidAt int
		change    func(*RunState)
	}{
		{"build", 1, func(st *RunState) { st.Evidence.Checkpoints[0].Build = "forged" }},
		{"earlier state", 2, func(st *RunState) { st.Evidence.Checkpoints[1].State = "forged" }},
		{"node", 1, func(st *RunState) { st.Evidence.Checkpoints[0].Changed[0] = "secret-forged" }},
		{"reordered", 1, func(st *RunState) { cs := st.Evidence.Checkpoints; cs[0], cs[1] = cs[1], cs[0] }},
		{"foreign run", 1, func(st *RunState) { st.RunID = "other" }},
		{"config", tip, func(st *RunState) { st.Inputs = map[string]string{"changed": "secret-value"} }},
		{"output", tip, func(st *RunState) { st.Nodes["task"].Output = "forged" }},
		{"model", tip, func(st *RunState) { st.Nodes["task"].ModelEnum = "forged" }},
		{"receipt", tip, func(st *RunState) { st.Nodes["task"].Finalized.HandoffJSON = []byte("forged") }},
		{"time", tip, func(st *RunState) { st.Nodes["task"].StartedAt = nil }},
		{"tail", tip - 1, func(st *RunState) { st.Evidence.Checkpoints = st.Evidence.Checkpoints[:tip-1] }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := cloneRunState(st)
			tc.change(bad)
			view := m.playbackEvidence(bad)
			if view.Verified || view.InvalidAt != tc.invalidAt || view.Root != "" || len(view.Checkpoints) != 0 {
				t.Fatalf("expected invalid checkpoint %d and withheld details, got %+v", tc.invalidAt, view)
			}
			prefix := bad.Evidence.clone()
			bad.Status = RunStatusRunning
			m.checkpoint(bad, false)
			if !reflect.DeepEqual(prefix, bad.Evidence) {
				t.Fatal("extended a broken chain")
			}
		})
	}
}

func TestRunEvidenceInterruptAndLegacy(t *testing.T) {
	m, _ := newTestEngineMgr(t, newMockLS(), false)
	st := &RunState{RunID: "interrupted", Status: RunStatusRunning, Evidence: &RunEvidence{}, Nodes: map[string]*NodeRunState{"a": {Status: NodeStatusRunning}}}
	m.checkpoint(st, false)
	m.writeRunSnapshot(st)
	writeColdRunFixture(t, m.dataDir, "legacy", RunStatusFailed, time.Now().UTC(), "")
	restart, err := NewManager(newMockLS(), m.dataDir)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := restart.PlaybackRun(st.RunID)
	if !got.Evidence.Verified || len(got.Evidence.Checkpoints) != 2 || got.Evidence.Checkpoints[1].Status != RunStatusFailed || got.Evidence.Checkpoints[1].Updates[0].Finished != 0 {
		t.Fatal("restart lost or invented timing evidence")
	}
	old, _ := restart.PlaybackRun("legacy")
	if old.Evidence != nil {
		t.Fatal("invented legacy evidence")
	}
	if _, err := restart.ResumeRun(t.Context(), "legacy"); err != nil {
		t.Fatal(err)
	}
	restart.WaitAll()
	old, _ = restart.PlaybackRun("legacy")
	if old.Evidence == nil || !old.Evidence.Partial || !old.Evidence.Verified {
		t.Fatal("legacy prefix not labeled partial")
	}

	// A damaged running snapshot must not be re-signed during crash recovery.
	st.Nodes["a"].Output = "edited"
	m.writeRunSnapshot(st)
	again, err := NewManager(nil, m.dataDir)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(m.dataDir, "runs", st.RunID+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var disk RunState
	if json.Unmarshal(raw, &disk) != nil || disk.Evidence.InvalidAt != 1 || len(disk.Evidence.Checkpoints) != 1 {
		t.Fatal("damaged history was extended during restart")
	}
	invalid, _ := again.PlaybackRun(st.RunID)
	if invalid.Evidence.Verified || invalid.Evidence.InvalidAt != 1 {
		t.Fatal("missing invalid mark")
	}
}

func TestRunEvidenceBoundedHistory(t *testing.T) {
	m, _ := newTestEngineMgr(t, newMockLS(), false)
	st := &RunState{RunID: "bounded", Evidence: &RunEvidence{}, Nodes: map[string]*NodeRunState{"n": {}}}
	for i := range maxRunCheckpoints + 3 {
		st.Nodes["n"].Attempts = i
		m.checkpoint(st, false)
	}
	view := m.playbackEvidence(st)
	if !view.Verified || !view.Partial || len(view.Checkpoints) != maxRunCheckpoints || view.Checkpoints[maxRunCheckpoints-1].Sequence != maxRunCheckpoints+3 {
		t.Fatal("did not retain verified prefix and newest state")
	}
}

func TestRunEvidenceConfigurationAndDeltas(t *testing.T) {
	m, _ := newTestEngineMgr(t, newMockLS(), false)
	st := &RunState{RunID: "delta", Evidence: &RunEvidence{}, Nodes: map[string]*NodeRunState{
		"b": {Status: NodeStatusPending}, "a": {Status: NodeStatusRunning, ModelEnum: "one"},
	}}
	m.checkpoint(st, false)
	m.checkpoint(st, false)
	st.Nodes["a"].ModelEnum = "two"
	m.checkpoint(st, false)
	st.Nodes["a"].HandoffDigest = "digest"
	m.checkpoint(st, false)
	m.checkpoint(st, true)
	cp := st.Evidence.Checkpoints
	if len(cp) != 4 || strings.Join(cp[0].Changed, ",") != "a,b" || strings.Join(cp[1].Changed, ",") != "a" || cp[1].Updates[0].Model == cp[0].Updates[0].Model || cp[1].Config == cp[0].Config {
		t.Fatal("expected only the changed node and model")
	}
	if cp[2].Updates[0].Receipt == "" || cp[2].Config != cp[1].Config || cp[3].Config == cp[2].Config || len(cp[3].Changed) != 0 {
		t.Fatal("config versus receipt change not recorded correctly")
	}
	other, _ := newTestEngineMgr(t, newMockLS(), false)
	if other.playbackEvidence(st).Verified {
		t.Fatal("history verified by a different installation")
	}
}
