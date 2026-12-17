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

func TestPlaybackProjection(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "runs"), 0o700); err != nil {
		t.Fatal(err)
	}
	base := time.Now().UTC()
	writeColdRunFixture(t, dir, "interrupted", RunStatusRunning, base, "private output")
	m, err := NewManager(nil, dir)
	if err != nil {
		t.Fatal(err)
	}
	start := base.Add(time.Minute)
	m.runs["hot"] = &RunState{
		RunID: "hot", PipelineName: "plan", Status: RunStatusRunning, CreatedAt: start,
		Inputs: map[string]string{"input": "private"}, WorkspaceURIs: []string{"private"},
		PipelineDescription: "private", Error: "private", CoordinatorConvID: "private",
		Layers: [][]string{{"z", "b"}, {"b", "missing"}},
		Nodes: map[string]*NodeRunState{
			"z": {ID: "z", Name: "Build", Agent: "builder", Status: NodeStatusRunning, StartedAt: &start,
				Output: "private", ConversationID: "private", Error: "private", Assessment: "private"},
			"a": {Status: NodeStatusPending},
			"b": {Status: NodeStatusPending},
			"c": {Status: NodeStatusPending},
		},
	}
	m.runIndex["hot"] = runSummary{RunID: "hot", Status: RunStatusFailed}
	summaries := m.PlaybackRuns()
	if len(summaries) != 2 || summaries[0].RunID != "hot" || summaries[0].Status != RunStatusRunning ||
		summaries[1].RunID != "interrupted" || summaries[1].Status != RunStatusFailed || m.coldCache.len() != 0 {
		t.Fatalf("expected newest-first summary without loading cold runs, got %+v", summaries)
	}
	hot, ok := m.PlaybackRun("hot")
	if !ok || len(hot.Nodes) != 4 {
		t.Fatalf("unexpected playback %+v", hot)
	}
	for i, id := range []string{"z", "b", "a", "c"} {
		if hot.Nodes[i].ID != id {
			t.Fatalf("unexpected layer order %+v", hot.Nodes)
		}
	}
	cold, ok := m.PlaybackRun("interrupted")
	if !ok || len(cold.Nodes) != 1 || cold.FinishedAt != nil || cold.Nodes[0].FinishedAt != nil {
		t.Fatalf("interrupted runs should keep missing times %+v", cold)
	}
	raw, err := json.Marshal([]any{summaries, hot, cold})
	if err != nil || strings.Contains(string(raw), "private") || strings.Contains(string(raw), "prompt") ||
		!strings.Contains(string(raw), `"agent":"builder"`) || strings.Contains(string(raw), "finished_at") {
		t.Fatalf("projection %s, err=%v", raw, err)
	}
	if _, ok := m.PlaybackRun("unknown"); ok {
		t.Fatal("unexpected playback for missing run")
	}
}

func TestPlaybackResumeKeepsRecordedTimes(t *testing.T) {
	ls := newMockLS()
	ls.failFirstAttempt = true
	m, _ := newTestEngineMgr(t, ls, false)
	first := runTestYAML(t, m, `
name: retry
nodes:
  - {id: build, prompt: Build, on_failure: fail_fast}
  - {id: test, prompt: Test, depends_on: [build]}
`, nil)
	build, check := first.Nodes["build"], first.Nodes["test"]
	if build.Status != NodeStatusFailed || build.StartedAt == nil || build.FinishedAt == nil ||
		check.Status != NodeStatusCancelled || check.StartedAt != nil || check.FinishedAt == nil {
		t.Fatalf("unexpected initial timings %+v, %+v", build.interval(), check.interval())
	}
	resumed, err := m.ResumeRun(t.Context(), first.RunID)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range resumed.Nodes {
		if n.Status != NodeStatusPending || n.StartedAt != nil || n.FinishedAt != nil || len(n.Previous) != 1 {
			t.Fatalf("expected a fresh pending pass for %s, got %+v", n.ID, n)
		}
	}
	// Neither the returned snapshot nor a later playback can mutate history.
	*resumed.Nodes["build"].Previous[0].FinishedAt = time.Time{}
	m.WaitAll()
	reloaded, err := NewManager(nil, m.dataDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, mgr := range []*Manager{m, reloaded} {
		got, ok := mgr.PlaybackRun(first.RunID)
		if !ok || got.Status != RunStatusCompleted || len(got.Nodes) != 2 || got.FinishedAt == nil {
			t.Fatalf("unexpected replay %+v", got)
		}
		for _, n := range got.Nodes {
			if n.Status != NodeStatusCompleted || n.StartedAt == nil || n.FinishedAt == nil || len(n.Previous) != 1 {
				t.Fatalf("expected both passes of %s, got %+v", n.ID, n)
			}
			want := first.Nodes[n.ID].interval()
			if !reflect.DeepEqual(n.Previous[0], want) {
				t.Fatalf("previous pass for %s: got %+v, want %+v", n.ID, n.Previous[0], want)
			}
			*n.Previous[0].FinishedAt = time.Time{}
		}
		again, ok := mgr.GetRun(first.RunID)
		if !ok || !again.Nodes["build"].Previous[0].FinishedAt.Equal(*build.FinishedAt) {
			t.Fatal("mutating the playback changed the stored checkpoint")
		}
	}
}

func TestPlaybackSkippedNodesHaveOnlyDecisionTimes(t *testing.T) {
	m, _ := newTestEngineMgr(t, newMockLS(), false)
	st := runTestYAML(t, m, `
name: skipped
inputs:
  enabled: {default: "no"}
nodes:
  - {id: optional, prompt: Build, condition: "inputs.enabled == 'yes'"}
  - {id: downstream, prompt: Test, depends_on: [optional]}
`, nil)
	for _, node := range st.Nodes {
		if node.Status != NodeStatusSkipped || node.StartedAt != nil || node.FinishedAt == nil ||
			node.FinishedAt.Before(st.CreatedAt) || node.FinishedAt.After(*st.FinishedAt) {
			t.Fatalf("invalid skip interval for %s: %+v", node.ID, node.interval())
		}
	}
}
