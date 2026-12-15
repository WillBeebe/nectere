package tui

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestOutcomeInspectorAndFollowChat(t *testing.T) {
	m := NewModel(Config{SwarmID: "run"}, newMockBidiClient(), nil)
	m.inspectorVP.Width = 80
	var det SwarmDetailResponse
	payload := `{"member":"coordinator","swarm":{"swarm_id":"run","title":"Calendar","board_seq":27,"status":"active"},"outcome":{"version":1,"view_revision":27,"attention_count":1,"text":"Needs attention · Review the destination\nGoal · Preserve printed dates\nWork empty · acceptance unknown · evidence unknown"}}`
	if err := json.Unmarshal([]byte(payload), &det); err != nil {
		t.Fatal(err)
	}
	m.swarmDetail = &det
	if text := m.renderSwarmTab(); !strings.Contains(text, det.Outcome.Text) || !strings.Contains(text, "1 pending attention") {
		t.Fatalf("lost decision: %q", text)
	}
	if m.acceptSwarmUpdate(&SwarmSnapshot{SwarmID: "run", BoardSeq: 26}) || m.acceptSwarmUpdate(&SwarmSnapshot{SwarmID: "other", BoardSeq: 30}) {
		t.Fatal("accepted a delayed update")
	}
	m.swarmDetail = surgeryToDetail(&TaskSurgeryResponse{Swarm: det.Swarm, Outcome: det.Outcome})
	if m.swarmDetail.Outcome != det.Outcome {
		t.Fatal("missing post-surgery decision")
	}
	det.Swarm.BoardSeq++
	if text := m.renderSwarmTab(); strings.Contains(text, "Review the destination") || !strings.Contains(text, "No current outcome") {
		t.Fatalf("stale decision: %q", text)
	}
	m.swarmDetail.Outcome = nil
	if text := m.renderSwarmTab(); !strings.Contains(text, "Calendar") || !strings.Contains(text, "unknown") {
		t.Fatalf("legacy view: %q", text)
	}
}
