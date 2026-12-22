package cogito

import (
	"errors"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestAdapters_DynamicIdentityRefreshAndClear(t *testing.T) {
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 14, 0, 0, 0, time.UTC), "boot-dyn-id")
	baseID := StreamIdentity{
		Runtime:            contract.RuntimeCodex,
		Source:             contract.SourceDriver,
		Mode:               ModeDriver,
		SessionIncarnation: "inc-dyn",
		SwarmID:            "swm-dyn",
		RootSwarmID:        "swm-dyn",
		MemberName:         "worker-1",
		MemberRole:         contract.RoleWorker,
		TaskName:           "task-a",
		TaskGeneration:     1,
	}
	adapter, err := NewRuntimeAdapter(baseID, clk)
	if err != nil {
		t.Fatalf("NewRuntimeAdapter: %v", err)
	}
	dyn, ok := adapter.(DynamicRuntimeAdapter)
	if !ok {
		t.Fatalf("expected CodexAdapter to implement DynamicRuntimeAdapter")
	}

	var next uint64
	resolveSeq := func(_ contract.TurnStreamKey, _ contract.EventSource, _ string) (uint64, bool, error) {
		next++
		return next, false, nil
	}

	// 1. Initial task-a gen 1.
	r1, err := dyn.AdaptWithSequence(baseID, CodexRawEvent{
		Method:      "turn/started",
		RawMetadata: RawMetadata{NativeEventID: "ev-1", LogicalTurnID: "t1"},
	}, resolveSeq)
	if err != nil || !r1.Emitted || r1.Event.TaskName != "task-a" || r1.Event.TaskGeneration != 1 || r1.Event.MonotonicSeq != 1 {
		t.Fatalf("unexpected r1: %+v err=%v", r1, err)
	}

	// 2. Rework bumps task-a to gen 2.
	idGen2 := baseID
	idGen2.TaskGeneration = 2
	r2, err := dyn.AdaptWithSequence(idGen2, CodexRawEvent{
		Method:      "turn/completed",
		RawMetadata: RawMetadata{NativeEventID: "ev-2", LogicalTurnID: "t1"},
	}, resolveSeq)
	if err != nil || !r2.Emitted || r2.Event.TaskName != "task-a" || r2.Event.TaskGeneration != 2 || r2.Event.MonotonicSeq != 2 {
		t.Fatalf("unexpected r2: %+v err=%v", r2, err)
	}

	// 3. Reassigned to task-b gen 1.
	idTaskB := baseID
	idTaskB.TaskName = "task-b"
	idTaskB.TaskGeneration = 1
	r3, err := dyn.AdaptWithSequence(idTaskB, CodexRawEvent{
		Method:      "turn/started",
		RawMetadata: RawMetadata{NativeEventID: "ev-3", LogicalTurnID: "t2"},
	}, resolveSeq)
	if err != nil || !r3.Emitted || r3.Event.TaskName != "task-b" || r3.Event.TaskGeneration != 1 || r3.Event.MonotonicSeq != 3 {
		t.Fatalf("unexpected r3: %+v err=%v", r3, err)
	}

	// 4. Member becomes idle (TaskName cleared to "", TaskGeneration 0) and hook source arrives.
	idIdleHook := baseID
	idIdleHook.TaskName = ""
	idIdleHook.TaskGeneration = 0
	idIdleHook.Source = contract.SourceHook
	idIdleHook.Mode = ModeHookInteractive
	r4, err := dyn.AdaptWithSequence(idIdleHook, CodexRawEvent{
		Method:      "hook_stop",
		RawMetadata: RawMetadata{NativeEventID: "ev-4", LogicalTurnID: "t2"},
	}, resolveSeq)
	if err != nil || !r4.Emitted || r4.Event.TaskName != "" || r4.Event.TaskGeneration != 0 ||
		r4.Event.Source != contract.SourceHook || !r4.Event.MissingHook || r4.Event.MonotonicSeq != 4 {
		t.Fatalf("unexpected r4: %+v err=%v", r4, err)
	}
}

func TestAdapters_SequenceResolverReplayAndRollback(t *testing.T) {
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 14, 10, 0, 0, time.UTC), "boot-seq-replay")
	id := StreamIdentity{
		Runtime:            contract.RuntimeClaude,
		Source:             contract.SourceDriver,
		Mode:               ModeDriver,
		SessionIncarnation: "inc-seq",
		SwarmID:            "swm-seq",
		RootSwarmID:        "swm-seq",
		MemberName:         "worker-1",
		MemberRole:         contract.RoleWorker,
	}
	adapter, err := NewRuntimeAdapter(id, clk)
	if err != nil {
		t.Fatalf("NewRuntimeAdapter: %v", err)
	}
	dyn := adapter.(DynamicRuntimeAdapter)

	var resolveCalls int
	seen := make(map[string]uint64)
	var seq uint64
	resolveSeq := func(_ contract.TurnStreamKey, _ contract.EventSource, evID string) (uint64, bool, error) {
		resolveCalls++
		if prev, ok := seen[evID]; ok {
			return prev, true, nil
		}
		seq++
		seen[evID] = seq
		return seq, false, nil
	}

	// Ignored delta MUST NOT invoke resolveSeq.
	noise, err := dyn.AdaptWithSequence(id, ClaudeRawEvent{Type: "assistant", IsDelta: true}, resolveSeq)
	if err != nil || noise.Emitted || !noise.Ignored || resolveCalls != 0 {
		t.Fatalf("expected noise ignored with 0 resolveCalls, got norm=%+v calls=%d err=%v", noise, resolveCalls, err)
	}

	// Turn 1 completes (seq=1).
	t1Done, err := dyn.AdaptWithSequence(id, ClaudeRawEvent{
		Type:        "result",
		RawMetadata: RawMetadata{NativeEventID: "t1-done", LogicalTurnID: "turn-1"},
	}, resolveSeq)
	if err != nil || !t1Done.Emitted || t1Done.Event.MonotonicSeq != 1 {
		t.Fatalf("t1Done failed: %+v err=%v", t1Done, err)
	}

	// Turn 2 starts (seq=2) and hits a verified checkpoint (seq=3).
	if _, err := dyn.AdaptWithSequence(id, ClaudeRawEvent{
		Type:        "turn_start",
		RawMetadata: RawMetadata{NativeEventID: "t2-start", LogicalTurnID: "turn-2"},
	}, resolveSeq); err != nil {
		t.Fatalf("t2 start: %v", err)
	}
	snapBeforeCP := dyn.SnapshotState()
	if _, err := dyn.AdaptWithSequence(id, ClaudeRawEvent{
		Type:               "tool_result",
		VerifiedCheckpoint: true,
		RawMetadata: RawMetadata{
			NativeEventID:     "t2-cp",
			LogicalTurnID:     "turn-2",
			CheckpointPayload: "verified-artifact-v1",
			Progress:          contract.ProgressDelta{VerifiedCheckpoints: 1},
		},
	}, resolveSeq); err != nil {
		t.Fatalf("t2 checkpoint: %v", err)
	}

	// Replay Turn 1's completion (replay=true) MUST NOT clobber Turn 2's active checkpoint state!
	replayRes, err := dyn.AdaptWithSequence(id, ClaudeRawEvent{
		Type:        "result",
		RawMetadata: RawMetadata{NativeEventID: "t1-done", LogicalTurnID: "turn-1"},
	}, resolveSeq)
	if err != nil || !replayRes.Emitted || replayRes.Event.MonotonicSeq != 1 {
		t.Fatalf("replay t1Done failed: %+v err=%v", replayRes, err)
	}

	// Interrupt Turn 2 -> checkpoint_intact signal must STILL be attached!
	intRes, err := dyn.AdaptWithSequence(id, ClaudeRawEvent{
		Type:        "canceled",
		RawMetadata: RawMetadata{NativeEventID: "t2-cancel", LogicalTurnID: "turn-2"},
	}, resolveSeq)
	if err != nil || !intRes.Emitted || intRes.Event.Phase != contract.PhaseInterrupted {
		t.Fatalf("t2 cancel failed: %+v err=%v", intRes, err)
	}
	hasCheckpointIntact := false
	for _, ref := range intRes.Event.EvidenceRefs {
		if ref.Kind == "signal" && ref.RefID == "checkpoint_intact" {
			hasCheckpointIntact = true
			break
		}
	}
	if !hasCheckpointIntact {
		t.Fatalf("expected checkpoint_intact preserved across replayed prior turn, refs=%+v", intRes.Event.EvidenceRefs)
	}

	// Resolver error must leave adapter state untouched.
	dyn.RestoreState(snapBeforeCP)
	wantErr := errors.New("db busy")
	if _, err := dyn.AdaptWithSequence(id, ClaudeRawEvent{
		Type:        "result",
		RawMetadata: RawMetadata{NativeEventID: "t2-fail-seq", LogicalTurnID: "turn-2"},
	}, func(contract.TurnStreamKey, contract.EventSource, string) (uint64, bool, error) {
		return 0, false, wantErr
	}); !errors.Is(err, wantErr) {
		t.Fatalf("expected resolver error %v, got %v", wantErr, err)
	}
	if dyn.LastSeq() != snapBeforeCP.seq {
		t.Fatalf("expected LastSeq unchanged (%d) after resolver error, got %d", snapBeforeCP.seq, dyn.LastSeq())
	}
}

func TestAdapters_NewHostDriverAndHookBoundariesAndNoiseParity(t *testing.T) {
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 14, 20, 0, 0, time.UTC), "boot-host-parity")
	baseID := func(rt contract.RuntimeKind, mode AdapterMode) StreamIdentity {
		src := contract.SourceDriver
		if mode != ModeDriver {
			src = contract.SourceHook
		}
		return StreamIdentity{
			Runtime:            rt,
			Source:             src,
			Mode:               mode,
			SessionIncarnation: "inc-host",
			SwarmID:            "swm-host",
			RootSwarmID:        "swm-host",
			MemberName:         "m1",
			MemberRole:         contract.RoleWorker,
		}
	}

	// 1. OpenCode: step_finish -> IgnoreTelemetry; tool_call{IsError} -> PhaseFailed;
	//    session/request_permission -> PhaseInterrupted; hook_session_error / hook_message_aborted -> MissingHook.
	oc, _ := NewRuntimeAdapter(baseID(contract.RuntimeOpenCode, ModeDriver), clk)
	stepFinish := OpenCodeRawEvent{Type: "step_finish"}
	if reason, ok := IsIgnoredRawEvent(stepFinish); !ok || reason != IgnoreTelemetry {
		t.Fatalf("IsIgnoredRawEvent(step_finish) = (%v, %v), want (IgnoreTelemetry, true)", reason, ok)
	}
	if res, err := oc.Adapt(stepFinish); err != nil || res.Emitted || res.IgnoreReason != IgnoreTelemetry {
		t.Fatalf("OpenCode step_finish adapt = (%+v, %v), want IgnoreTelemetry", res, err)
	}
	if res, err := oc.Adapt(OpenCodeRawEvent{Type: "tool_call", IsError: true}); err != nil || !res.Emitted || res.Event.Phase != contract.PhaseFailed {
		t.Fatalf("OpenCode tool_call{IsError} = (%+v, %v), want PhaseFailed", res, err)
	}
	if res, err := oc.Adapt(OpenCodeRawEvent{Type: "session/request_permission"}); err != nil || !res.Emitted || res.Event.Phase != contract.PhaseInterrupted {
		t.Fatalf("OpenCode session/request_permission = (%+v, %v), want PhaseInterrupted", res, err)
	}
	for _, tc := range []struct {
		typ   string
		phase contract.TurnPhase
	}{
		{"hook_session_start", contract.PhaseStartup},
		{"hook_session_error", contract.PhaseFailed},
		{"hook_post_tool_use_failure", contract.PhaseFailed},
		{"hook_message_aborted", contract.PhaseInterrupted},
	} {
		res, err := oc.Adapt(OpenCodeRawEvent{Type: tc.typ})
		if err != nil || !res.Emitted || res.Event.Phase != tc.phase || !res.Event.MissingHook || res.Event.CoverageGapReason != contract.ReasonCoverageGap {
			t.Fatalf("OpenCode %s = (%+v, %v), want phase=%s MissingHook=true", tc.typ, res, err, tc.phase)
		}
	}

	// 2. Cursor: tool_call{IsError} -> PhaseFailed; session/request_permission -> PhaseInterrupted; hook_session_start -> MissingHook.
	cu, _ := NewRuntimeAdapter(baseID(contract.RuntimeCursor, ModeDriver), clk)
	if reason, ok := IsIgnoredRawEvent(CursorRawEvent{Type: "tool_call", IsError: true}); ok {
		t.Fatalf("IsIgnoredRawEvent wrongly suppressed Cursor tool_call{IsError:true}: %v", reason)
	}
	if res, err := cu.Adapt(CursorRawEvent{Type: "tool_call", IsError: true}); err != nil || !res.Emitted || res.Event.Phase != contract.PhaseFailed {
		t.Fatalf("Cursor tool_call{IsError} = (%+v, %v), want PhaseFailed", res, err)
	}
	if res, err := cu.Adapt(CursorRawEvent{Type: "session/request_permission"}); err != nil || !res.Emitted || res.Event.Phase != contract.PhaseInterrupted {
		t.Fatalf("Cursor session/request_permission = (%+v, %v), want PhaseInterrupted", res, err)
	}
	if res, err := cu.Adapt(CursorRawEvent{Type: "hook_session_start"}); err != nil || !res.Emitted || res.Event.Phase != contract.PhaseStartup || !res.Event.MissingHook {
		t.Fatalf("Cursor hook_session_start = (%+v, %v), want PhaseStartup MissingHook=true", res, err)
	}

	// 3. Codex: thread/status/changed error -> PhaseFailed (non-error ignored); canceled & unexpected EOF -> PhaseInterrupted; hook_user_prompt_submit -> MissingHook.
	cx, _ := NewRuntimeAdapter(baseID(contract.RuntimeCodex, ModeDriver), clk)
	if reason, ok := IsIgnoredRawEvent(CodexRawEvent{Method: "thread/status/changed", TurnStatus: "running"}); !ok || reason != IgnoreStatusNoise {
		t.Fatalf("expected non-error thread/status/changed ignored, got (%v, %v)", reason, ok)
	}
	if _, ok := IsIgnoredRawEvent(CodexRawEvent{Method: "thread/status/changed", TurnStatus: "systemError"}); ok {
		t.Fatal("thread/status/changed systemError must NOT be ignored")
	}
	if res, err := cx.Adapt(CodexRawEvent{Method: "thread/status/changed", TurnStatus: "systemError"}); err != nil || !res.Emitted || res.Event.Phase != contract.PhaseFailed {
		t.Fatalf("Codex thread/status/changed systemError = (%+v, %v), want PhaseFailed", res, err)
	}
	if res, err := cx.Adapt(CodexRawEvent{Method: "canceled"}); err != nil || !res.Emitted || res.Event.Phase != contract.PhaseInterrupted {
		t.Fatalf("Codex canceled = (%+v, %v), want PhaseInterrupted", res, err)
	}
	if res, err := cx.Adapt(CodexRawEvent{Method: "eof", UnexpectedEOF: true}); err != nil || !res.Emitted || res.Event.Phase != contract.PhaseInterrupted {
		t.Fatalf("Codex unexpected eof = (%+v, %v), want PhaseInterrupted", res, err)
	}
	if res, err := cx.Adapt(CodexRawEvent{Method: "hook_user_prompt_submit"}); err != nil || !res.Emitted || res.Event.Phase != contract.PhasePreTurn || !res.Event.MissingHook {
		t.Fatalf("Codex hook_user_prompt_submit = (%+v, %v), want PhasePreTurn MissingHook=true", res, err)
	}

	// 4. Claude: hook_session_start & hook_post_tool_use -> MissingHook; DisableAllHooks under non-driver -> MissingHook.
	cl, _ := NewRuntimeAdapter(baseID(contract.RuntimeClaude, ModeDriver), clk)
	if res, err := cl.Adapt(ClaudeRawEvent{Type: "hook_session_start"}); err != nil || !res.Emitted || res.Event.Phase != contract.PhaseStartup || !res.Event.MissingHook {
		t.Fatalf("Claude hook_session_start = (%+v, %v), want PhaseStartup MissingHook=true", res, err)
	}
	if res, err := cl.Adapt(ClaudeRawEvent{Type: "hook_post_tool_use", IsError: true}); err != nil || !res.Emitted || res.Event.Phase != contract.PhaseFailed || !res.Event.MissingHook {
		t.Fatalf("Claude hook_post_tool_use{IsError} = (%+v, %v), want PhaseFailed MissingHook=true", res, err)
	}
	clBypass, _ := NewRuntimeAdapter(baseID(contract.RuntimeClaude, ModeSpawnedWorkerBearerBypass), clk)
	if res, err := clBypass.Adapt(ClaudeRawEvent{Type: "turn_start", DisableAllHooks: true, WorkerBearer: true}); err != nil || !res.Emitted || !res.Event.MissingHook || res.Event.CoverageGapReason != contract.ReasonCoverageGap {
		t.Fatalf("Claude bearer-bypass hook mode must report MissingHook=true, got %+v err=%v", res, err)
	}
}
