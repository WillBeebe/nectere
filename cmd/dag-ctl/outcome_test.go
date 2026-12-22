package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestOutcomePrettyUsesSameTextAndHandlesLegacy(t *testing.T) {
	s := &swarm.SwarmSnapshot{SwarmID: "run", Title: "Calendar", GoalPurpose: "Preserve printed dates", BoardSeq: 27, Status: swarm.SwarmStatusActive,
		Attention: []swarm.AttentionEvent{{ID: "event", Kind: "pending_permission", Pending: true, Summary: "Review the destination"}}}
	o := swarm.BuildOutcome(s, swarm.ComputeEffectiveTaskStats(s))
	body := map[string]any{"swarm": s, "outcome": o}
	printView := func() string {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		return captureStdout(t, func() { printSwarmPretty(raw) })
	}
	if text := printView(); !strings.HasPrefix(text, o.Text) || !strings.Contains(text, "Review the destination") || !strings.Contains(text, "Board=#27") {
		t.Fatalf("unexpected pretty text: %q", text)
	}
	s.BoardSeq++
	if text := printView(); strings.Contains(text, "Review the destination") || !strings.Contains(text, "unknown") {
		t.Fatalf("stale view: %q", text)
	}
	delete(body, "outcome")
	if text := printView(); !strings.Contains(text, "No current outcome") || !strings.Contains(text, "Swarm: run") {
		t.Fatalf("legacy view: %q", text)
	}
}
