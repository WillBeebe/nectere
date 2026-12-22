package swarm

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

func TestGraphAckFirstAcrossConcurrentTabs(t *testing.T) {
	ls := &liveSwarm{graphLaunch: time.Now().Add(-50 * time.Millisecond)}
	m := &Manager{swarms: map[string]*liveSwarm{"fresh": ls, "restored": {}}}
	before := telemetry.Default().GraphLaunch.Snapshot()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			m.RecordGraphAck("fresh", true)
			m.RecordGraphAck("fresh", false)
			m.RecordGraphAck("restored", true)
			m.RecordGraphAck("unknown", false)
		})
	}
	wg.Wait()
	after := telemetry.Default().GraphLaunch.Snapshot()
	if after.First.Count-before.First.Count != 1 || after.Provisional.Count-before.Provisional.Count != 1 || after.Authoritative.Count-before.Authoritative.Count != 1 || after.Subsecond-before.Subsecond != 1 {
		t.Fatalf("before %+v, after %+v", before, after)
	}
	if after.PromptToFirstAck.Count != before.PromptToFirstAck.Count {
		t.Fatalf("unexpected prompt_to_first_ack change without promptSubmit: before=%+v after=%+v", before, after)
	}
}

func TestGraphAckPromptSubmittedFlow(t *testing.T) {
	h := newFastHarness(t)

	// Valid non-future PromptSubmittedAt + FastStart records PromptToInit and first ack only.
	before := telemetry.Default().GraphLaunch.Snapshot()
	t0 := time.Now().Add(-40 * time.Millisecond)
	snap, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Prompt Telemetry Valid",
		GoalPurpose:       "Verify prompt-to-paint metrics",
		CoordinatorConvID: "coord-prompt-valid",
		PromptSubmittedAt: t0,
		FastStart:         true,
	})
	if err != nil {
		t.Fatalf("InitSwarm(valid): %v", err)
	}
	afterInit := telemetry.Default().GraphLaunch.Snapshot()
	if afterInit.PromptToInit.Count-before.PromptToInit.Count != 1 || afterInit.FastStartHits-before.FastStartHits != 1 {
		t.Fatalf("InitSwarm(valid) did not record PromptToInit/FastStartHits: before=%+v after=%+v", before, afterInit)
	}
	if afterInit.PromptToFirstAck.Count != before.PromptToFirstAck.Count {
		t.Fatalf("PromptToFirstAck incremented before ack: %+v", afterInit)
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			h.mgr.RecordGraphAck(snap.SwarmID, true)
			h.mgr.RecordGraphAck(snap.SwarmID, false)
		})
	}
	wg.Wait()
	elapsed := time.Since(t0)
	afterAck := telemetry.Default().GraphLaunch.Snapshot()
	if afterAck.PromptToFirstAck.Count-before.PromptToFirstAck.Count != 1 {
		t.Fatalf("RecordGraphAck(valid) mismatch: before=%+v after=%+v", before, afterAck)
	}
	if elapsed < time.Second && afterAck.PromptUnder1s-before.PromptUnder1s != 1 {
		t.Fatalf("RecordGraphAck(valid) expected PromptUnder1s increment (elapsed=%v): before=%+v after=%+v", elapsed, before, afterAck)
	}

	// Deterministic direct ack test for <250ms and <1s thresholds without InitSwarm I/O jitter.
	directBefore := telemetry.Default().GraphLaunch.Snapshot()
	now := time.Now()
	directMgr := &Manager{swarms: map[string]*liveSwarm{
		"direct-fast": {graphLaunch: now.Add(-10 * time.Millisecond), promptSubmit: now.Add(-20 * time.Millisecond)},
	}}
	directMgr.RecordGraphAck("direct-fast", true)
	directMgr.RecordGraphAck("direct-fast", false)
	directAfter := telemetry.Default().GraphLaunch.Snapshot()
	if directAfter.PromptToFirstAck.Count-directBefore.PromptToFirstAck.Count != 1 || directAfter.PromptUnder250ms-directBefore.PromptUnder250ms != 1 || directAfter.PromptUnder1s-directBefore.PromptUnder1s != 1 {
		t.Fatalf("direct RecordGraphAck thresholds mismatch: before=%+v after=%+v", directBefore, directAfter)
	}

	// Zero or future PromptSubmittedAt must not record prompt-to-init or prompt-to-ack.
	for _, tc := range []struct {
		name string
		ts   time.Time
		conv string
	}{
		{name: "zero", conv: "coord-prompt-zero"},
		{name: "future", ts: time.Now().Add(time.Minute), conv: "coord-prompt-future"},
	} {
		pre := telemetry.Default().GraphLaunch.Snapshot()
		s2, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
			Title:             "Prompt Telemetry " + tc.name,
			GoalPurpose:       "Verify guard against " + tc.name + " timestamp",
			CoordinatorConvID: tc.conv,
			PromptSubmittedAt: tc.ts,
			FastStart:         true,
		})
		if err != nil {
			t.Fatalf("InitSwarm(%s): %v", tc.name, err)
		}
		h.mgr.RecordGraphAck(s2.SwarmID, true)
		h.mgr.RecordGraphAck(s2.SwarmID, false)
		post := telemetry.Default().GraphLaunch.Snapshot()
		if post.PromptToInit.Count != pre.PromptToInit.Count || post.FastStartHits != pre.FastStartHits || post.PromptToFirstAck.Count != pre.PromptToFirstAck.Count {
			t.Fatalf("%s timestamp polluted prompt telemetry: pre=%+v post=%+v", tc.name, pre, post)
		}
	}
}

func TestGraphAckInitSwarmRequestJSONOmitZero(t *testing.T) {
	// Unset optional telemetry fields must be completely omitted from marshaled JSON
	// so nested-child PayloadHash stays byte-for-byte identical across upgrades.
	unsetReq := InitSwarmRequest{
		GoalPurpose:    "g",
		ParentSwarmID:  "p",
		ParentTaskName: "t",
		ChildRequestID: "r",
	}
	raw, err := json.Marshal(unsetReq)
	if err != nil {
		t.Fatalf("json.Marshal(unset): %v", err)
	}
	if strings.Contains(string(raw), "prompt_submitted_at") || strings.Contains(string(raw), "fast_start") {
		t.Fatalf("unset telemetry fields leaked into JSON: %s", string(raw))
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("json.Unmarshal(unset): %v", err)
	}
	if _, ok := fields["prompt_submitted_at"]; ok {
		t.Fatalf("prompt_submitted_at key present in %s", string(raw))
	}
	if _, ok := fields["fast_start"]; ok {
		t.Fatalf("fast_start key present in %s", string(raw))
	}
	const wantUnsetJSON = `{"child_request_id":"r","title":"","goal_purpose":"g","coordinator_conversation_id":"","parent_swarm_id":"p","parent_task_name":"t"}`
	if string(raw) != wantUnsetJSON {
		t.Fatalf("unset JSON changed:\n got: %s\nwant: %s", string(raw), wantUnsetJSON)
	}

	// Non-zero PromptSubmittedAt and FastStart=true marshal and round-trip cleanly.
	wantTS := time.Date(2026, 12, 22, 4, 0, 0, 123456000, time.UTC)
	setReq := InitSwarmRequest{
		GoalPurpose:       "g",
		PromptSubmittedAt: wantTS,
		FastStart:         true,
	}
	setRaw, err := json.Marshal(setReq)
	if err != nil {
		t.Fatalf("json.Marshal(set): %v", err)
	}
	if !strings.Contains(string(setRaw), `"prompt_submitted_at"`) || !strings.Contains(string(setRaw), `"fast_start":true`) {
		t.Fatalf("expected telemetry fields in JSON, got %s", string(setRaw))
	}
	var decoded InitSwarmRequest
	if err := json.Unmarshal(setRaw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal(set): %v", err)
	}
	if !decoded.PromptSubmittedAt.Equal(wantTS) || !decoded.FastStart {
		t.Fatalf("round-trip mismatch: got %+v", decoded)
	}
}
