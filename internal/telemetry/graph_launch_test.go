package telemetry

import (
	"encoding/json"
	"testing"
	"time"
)

func TestSignedPlanThreshold(t *testing.T) {
	var m GraphLaunchMetrics
	m.SignedPlan(99*time.Millisecond, true)
	m.SignedPlan(100*time.Millisecond, true)
	m.SignedPlan(time.Millisecond, false)
	s := m.Snapshot()
	if s.SignedPlanReady.Count != 2 || s.Under100ms != 1 || s.PlanErrors != 1 || s.First.Count != 0 {
		t.Fatalf("unexpected signed plan counters %+v", s)
	}
}

func TestGraphLaunchPromptToPaint(t *testing.T) {
	var nilMetrics *GraphLaunchMetrics
	nilMetrics.PromptToInit(10*time.Millisecond, true)
	nilMetrics.PromptToFirstAck(10*time.Millisecond, true)

	var m GraphLaunchMetrics
	// Negative durations are ignored cleanly.
	m.PromptToInit(-time.Millisecond, true)
	m.PromptToFirstAck(-time.Millisecond, true)

	m.PromptToInit(40*time.Millisecond, true)
	m.PromptToInit(300*time.Millisecond, false)

	// <250ms first ack counts toward both prompt_under_250ms and prompt_under_1s.
	m.PromptToFirstAck(249*time.Millisecond, true)
	// >=250ms and <1s first ack counts only toward prompt_under_1s.
	m.PromptToFirstAck(250*time.Millisecond, true)
	m.PromptToFirstAck(999*time.Millisecond, true)
	// >=1s first ack counts in histogram only.
	m.PromptToFirstAck(time.Second, true)
	// Non-first ack is ignored.
	m.PromptToFirstAck(10*time.Millisecond, false)

	s := m.Snapshot()
	if s.PromptToInit.Count != 2 || s.FastStartHits != 1 {
		t.Fatalf("unexpected PromptToInit snapshot: %+v", s)
	}
	if s.PromptToFirstAck.Count != 4 || s.PromptUnder250ms != 1 || s.PromptUnder1s != 3 {
		t.Fatalf("unexpected PromptToFirstAck snapshot: %+v", s)
	}

	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var wire map[string]any
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	for _, key := range []string{"prompt_to_init", "prompt_to_first_ack", "prompt_under_250ms", "prompt_under_1s", "fast_start_hits"} {
		if _, ok := wire[key]; !ok {
			t.Fatalf("missing JSON key %q in %s", key, string(raw))
		}
	}
}

func TestGraphLaunchPromptToPaintDisabled(t *testing.T) {
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "1")
	var m GraphLaunchMetrics
	m.PromptToInit(10*time.Millisecond, true)
	m.PromptToFirstAck(10*time.Millisecond, true)
	s := m.Snapshot()
	if s.PromptToInit.Count != 0 || s.PromptToFirstAck.Count != 0 || s.PromptUnder250ms != 0 || s.PromptUnder1s != 0 || s.FastStartHits != 0 {
		t.Fatalf("disabled telemetry recorded prompt metrics: %+v", s)
	}
}
