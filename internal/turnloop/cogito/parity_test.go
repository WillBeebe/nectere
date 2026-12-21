package cogito

import (
	"context"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func testClock() *contract.FakeClock {
	clk := contract.NewFakeClock(
		time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC),
		"boot-cogito-test-01",
	)
	clk.Advance(119 * time.Second)
	return clk
}

func makeLogicalTraceForRuntime(rt contract.RuntimeKind) []any {
	cpMeta := RawMetadata{
		NativeEventID:     "ev-cp-1",
		LogicalTurnID:     "turn-1",
		Progress:          contract.ProgressDelta{VerifiedCheckpoints: 1, Elapsed: 2 * time.Second},
		CheckpointPayload: "state-checkpoint-v1",
	}
	postMeta := RawMetadata{
		NativeEventID:   "ev-post-1",
		LogicalTurnID:   "turn-1",
		Progress:        contract.ProgressDelta{AcceptedOutputs: 1, Elapsed: 5 * time.Second},
		ArtifactPayload: "artifact-final-v1",
	}
	failMeta := RawMetadata{
		NativeEventID: "ev-fail-2",
		LogicalTurnID: "turn-2",
		Progress:      contract.ProgressDelta{Retries: 1, Elapsed: time.Second},
		Signal:        "quota_exhausted",
	}

	switch rt {
	case contract.RuntimeAntigravity:
		return []any{
			AntigravityRawEvent{Kind: "session_start", RawMetadata: RawMetadata{NativeEventID: "ev-start"}},
			AntigravityRawEvent{Kind: "send_cascade_message", RawMetadata: RawMetadata{NativeEventID: "ev-pre-1", LogicalTurnID: "turn-1"}},
			AntigravityRawEvent{Kind: "token_delta", RawMetadata: RawMetadata{RawText: "streaming chunk"}},
			AntigravityRawEvent{Kind: "heartbeat"},
			AntigravityRawEvent{Kind: "telemetry"},
			AntigravityRawEvent{Kind: "decision_echo"},
			AntigravityRawEvent{Kind: "trajectory_checkpoint", VerifiedCheckpoint: true, RawMetadata: cpMeta},
			AntigravityRawEvent{Kind: "trajectory_idle", RawMetadata: postMeta},
			AntigravityRawEvent{Kind: "send_cascade_message", RawMetadata: RawMetadata{NativeEventID: "ev-pre-2", LogicalTurnID: "turn-2"}},
			AntigravityRawEvent{Kind: "trajectory_error", RawMetadata: failMeta},
			AntigravityRawEvent{Kind: "send_cascade_message", RawMetadata: RawMetadata{NativeEventID: "ev-pre-3", LogicalTurnID: "turn-3"}},
			AntigravityRawEvent{Kind: "trajectory_cancelled", RawMetadata: RawMetadata{NativeEventID: "ev-int-3", LogicalTurnID: "turn-3"}},
		}
	case contract.RuntimeClaude:
		return []any{
			ClaudeRawEvent{Type: "system", Subtype: "init", RawMetadata: RawMetadata{NativeEventID: "ev-start"}},
			ClaudeRawEvent{Type: "turn_start", RawMetadata: RawMetadata{NativeEventID: "ev-pre-1", LogicalTurnID: "turn-1"}},
			ClaudeRawEvent{Type: "thinking", IsDelta: true, RawMetadata: RawMetadata{RawText: "private thought"}},
			ClaudeRawEvent{Type: "assistant", IsDelta: true, RawMetadata: RawMetadata{RawText: "token chunk"}},
			ClaudeRawEvent{Type: "heartbeat"},
			ClaudeRawEvent{Type: "decision_echo"},
			ClaudeRawEvent{Type: "tool_result", VerifiedCheckpoint: true, RawMetadata: cpMeta},
			ClaudeRawEvent{Type: "result", IsError: false, RawMetadata: postMeta},
			ClaudeRawEvent{Type: "turn_start", RawMetadata: RawMetadata{NativeEventID: "ev-pre-2", LogicalTurnID: "turn-2"}},
			ClaudeRawEvent{Type: "error", RawMetadata: failMeta},
			ClaudeRawEvent{Type: "turn_start", RawMetadata: RawMetadata{NativeEventID: "ev-pre-3", LogicalTurnID: "turn-3"}},
			ClaudeRawEvent{Type: "canceled", RawMetadata: RawMetadata{NativeEventID: "ev-int-3", LogicalTurnID: "turn-3"}},
		}
	case contract.RuntimeCodex:
		return []any{
			CodexRawEvent{Method: "session/started", RawMetadata: RawMetadata{NativeEventID: "ev-start"}},
			CodexRawEvent{Method: "turn/started", RawMetadata: RawMetadata{NativeEventID: "ev-pre-1", LogicalTurnID: "turn-1"}},
			CodexRawEvent{Method: "item/agentMessage/delta", RawMetadata: RawMetadata{RawText: "delta"}},
			CodexRawEvent{Method: "item/plan/delta", RawMetadata: RawMetadata{RawText: "plan"}},
			CodexRawEvent{Method: "thread/tokenUsage/updated"},
			CodexRawEvent{Method: "thread/status/changed"},
			CodexRawEvent{Method: "item/completed", VerifiedCheckpoint: true, RawMetadata: cpMeta},
			CodexRawEvent{Method: "turn/completed", TurnStatus: "completed", RawMetadata: postMeta},
			CodexRawEvent{Method: "turn/started", RawMetadata: RawMetadata{NativeEventID: "ev-pre-2", LogicalTurnID: "turn-2"}},
			CodexRawEvent{Method: "turn/completed", TurnStatus: "failed", RawMetadata: failMeta},
			CodexRawEvent{Method: "turn/started", RawMetadata: RawMetadata{NativeEventID: "ev-pre-3", LogicalTurnID: "turn-3"}},
			CodexRawEvent{Method: "turn/completed", TurnStatus: "interrupted", RawMetadata: RawMetadata{NativeEventID: "ev-int-3", LogicalTurnID: "turn-3"}},
		}
	case contract.RuntimeCursor:
		return []any{
			CursorRawEvent{Type: "system", RawMetadata: RawMetadata{NativeEventID: "ev-start"}},
			CursorRawEvent{Type: "turn_start", RawMetadata: RawMetadata{NativeEventID: "ev-pre-1", LogicalTurnID: "turn-1"}},
			CursorRawEvent{Type: "assistant", IsDelta: true, RawMetadata: RawMetadata{RawText: "delta"}},
			CursorRawEvent{Type: "thinking", IsDelta: true},
			CursorRawEvent{Type: "receipt"},
			CursorRawEvent{Type: "tool_call"},
			CursorRawEvent{Type: "tool_result", VerifiedCheckpoint: true, RawMetadata: cpMeta},
			CursorRawEvent{Type: "result", IsError: false, RawMetadata: postMeta},
			CursorRawEvent{Type: "turn_start", RawMetadata: RawMetadata{NativeEventID: "ev-pre-2", LogicalTurnID: "turn-2"}},
			CursorRawEvent{Type: "result", IsError: true, RawMetadata: failMeta},
			CursorRawEvent{Type: "turn_start", RawMetadata: RawMetadata{NativeEventID: "ev-pre-3", LogicalTurnID: "turn-3"}},
			CursorRawEvent{Type: "canceled", RawMetadata: RawMetadata{NativeEventID: "ev-int-3", LogicalTurnID: "turn-3"}},
		}
	case contract.RuntimeOpenCode:
		return []any{
			OpenCodeRawEvent{Type: "system", RawMetadata: RawMetadata{NativeEventID: "ev-start"}},
			OpenCodeRawEvent{Type: "turn_start", RawMetadata: RawMetadata{NativeEventID: "ev-pre-1", LogicalTurnID: "turn-1"}},
			OpenCodeRawEvent{Type: "assistant", IsDelta: true, RawMetadata: RawMetadata{RawText: "delta"}},
			OpenCodeRawEvent{Type: "heartbeat"},
			OpenCodeRawEvent{Type: "telemetry"},
			OpenCodeRawEvent{Type: "tool_call"},
			OpenCodeRawEvent{Type: "tool_result", VerifiedCheckpoint: true, RawMetadata: cpMeta},
			OpenCodeRawEvent{Type: "result", IsError: false, RawMetadata: postMeta},
			OpenCodeRawEvent{Type: "turn_start", RawMetadata: RawMetadata{NativeEventID: "ev-pre-2", LogicalTurnID: "turn-2"}},
			OpenCodeRawEvent{Type: "error", RawMetadata: failMeta},
			OpenCodeRawEvent{Type: "turn_start", RawMetadata: RawMetadata{NativeEventID: "ev-pre-3", LogicalTurnID: "turn-3"}},
			OpenCodeRawEvent{Type: "canceled", RawMetadata: RawMetadata{NativeEventID: "ev-int-3", LogicalTurnID: "turn-3"}},
		}
	case contract.RuntimeVertexMaaS:
		return []any{
			VertexMaaSRawEvent{Type: "session_start", RawMetadata: RawMetadata{NativeEventID: "ev-start"}},
			VertexMaaSRawEvent{Type: "turn_start", RawMetadata: RawMetadata{NativeEventID: "ev-pre-1", LogicalTurnID: "turn-1"}},
			VertexMaaSRawEvent{Type: "assistant", IsDelta: true, RawMetadata: RawMetadata{RawText: "delta"}},
			VertexMaaSRawEvent{Type: "heartbeat"},
			VertexMaaSRawEvent{Type: "telemetry"},
			VertexMaaSRawEvent{Type: "tool_call"},
			VertexMaaSRawEvent{Type: "tool_result", VerifiedCheckpoint: true, RawMetadata: cpMeta},
			VertexMaaSRawEvent{Type: "result", IsError: false, RawMetadata: postMeta},
			VertexMaaSRawEvent{Type: "turn_start", RawMetadata: RawMetadata{NativeEventID: "ev-pre-2", LogicalTurnID: "turn-2"}},
			VertexMaaSRawEvent{Type: "error", RawMetadata: failMeta},
			VertexMaaSRawEvent{Type: "turn_start", RawMetadata: RawMetadata{NativeEventID: "ev-pre-3", LogicalTurnID: "turn-3"}},
			VertexMaaSRawEvent{Type: "canceled", RawMetadata: RawMetadata{NativeEventID: "ev-int-3", LogicalTurnID: "turn-3"}},
		}
	case contract.RuntimeExec:
		return []any{
			ExecRawEvent{Type: "init", ZeroLLMTokens: true, RawMetadata: RawMetadata{NativeEventID: "ev-start"}},
			ExecRawEvent{Type: "wake", ZeroLLMTokens: true, RawMetadata: RawMetadata{NativeEventID: "ev-pre-1", LogicalTurnID: "turn-1"}},
			ExecRawEvent{Type: "ping", ZeroLLMTokens: true},
			ExecRawEvent{Type: "heartbeat", ZeroLLMTokens: true},
			ExecRawEvent{Type: "telemetry", ZeroLLMTokens: true},
			ExecRawEvent{Type: "receipt", ZeroLLMTokens: true},
			ExecRawEvent{Type: "checkpoint", ZeroLLMTokens: true, RawMetadata: cpMeta},
			ExecRawEvent{Type: "turn_result", OK: true, ZeroLLMTokens: true, RawMetadata: postMeta},
			ExecRawEvent{Type: "wake", ZeroLLMTokens: true, RawMetadata: RawMetadata{NativeEventID: "ev-pre-2", LogicalTurnID: "turn-2"}},
			ExecRawEvent{Type: "turn_result", OK: false, ZeroLLMTokens: true, RawMetadata: failMeta},
			ExecRawEvent{Type: "wake", ZeroLLMTokens: true, RawMetadata: RawMetadata{NativeEventID: "ev-pre-3", LogicalTurnID: "turn-3"}},
			ExecRawEvent{Type: "canceled", ZeroLLMTokens: true, RawMetadata: RawMetadata{NativeEventID: "ev-int-3", LogicalTurnID: "turn-3"}},
		}
	default:
		panic("unexpected runtime: " + string(rt))
	}
}

func TestAllSixRuntimesLogicalTraceParity(t *testing.T) {
	ctx := context.Background()
	runtimes := SupportedRuntimes()
	if len(runtimes) != 7 {
		t.Fatalf("expected 7 supported runtimes (6 models + exec), got %d", len(runtimes))
	}

	type parityFrame struct {
		phase         contract.TurnPhase
		seq           uint64
		turnID        string
		progress      contract.ProgressDelta
		changed       bool
		blocker       contract.BlockerKind
		blockerReason contract.ReasonCode
		safeHandoff   bool
		safeYield     bool
		missingFact   string
	}

	var baseline []parityFrame
	var baselineRT contract.RuntimeKind

	for _, rt := range runtimes {
		clk := testClock()
		obs := NewObserver(ObserverConfig{Clock: clk})
		role := contract.RoleWorker
		if rt == contract.RuntimeExec {
			role = contract.RoleExec
		}
		adapter, err := NewRuntimeAdapter(StreamIdentity{
			Runtime:            rt,
			Mode:               ModeDriver,
			SessionIncarnation: "inc-parity-01",
			SwarmID:            "swm-parity-01",
			RootSwarmID:        "swm-parity-root",
			MemberName:         "worker-parity",
			MemberRole:         role,
			TaskName:           "task_parity",
			TaskGeneration:     1,
		}, clk)
		if err != nil {
			t.Fatalf("NewRuntimeAdapter(%s): %v", rt, err)
		}

		rawTrace := makeLogicalTraceForRuntime(rt)
		emittedCount := 0
		ignoredCount := 0
		for i, raw := range rawTrace {
			clk.Advance(time.Second)
			res, err := adapter.AdaptAndObserve(ctx, obs, raw)
			if err != nil {
				t.Fatalf("runtime %s step %d: AdaptAndObserve failed: %v", rt, i, err)
			}
			if res.Emitted {
				emittedCount++
			}
			if res.Ignored {
				ignoredCount++
			}
		}

		if emittedCount != 8 {
			t.Fatalf("runtime %s: expected 8 emitted logical events, got %d", rt, emittedCount)
		}
		if ignoredCount != 4 {
			t.Fatalf("runtime %s: expected 4 ignored non-recursive noise frames, got %d", rt, ignoredCount)
		}
		if adapter.LastSeq() != 8 {
			t.Fatalf("runtime %s: ignored frames advanced sequence: got %d, want 8", rt, adapter.LastSeq())
		}
		stats := obs.Stats()
		if stats.ExtraLLMCalls != 0 {
			t.Fatalf("runtime %s: ExtraLLMCalls must be 0, got %d", rt, stats.ExtraLLMCalls)
		}
		if stats.TotalMissingEvents != 0 || stats.GapsDetected != 0 {
			t.Fatalf("runtime %s: unexpected gaps: %+v", rt, stats)
		}

		history := obs.History()
		if len(history) != 8 {
			t.Fatalf("runtime %s: history len %d, want 8", rt, len(history))
		}
		frames := make([]parityFrame, 0, len(history))
		for _, rec := range history {
			if rec.Event.Cogito == nil {
				t.Fatalf("runtime %s event %s missing CogitoObservation", rt, rec.Event.EventID)
			}
			frames = append(frames, parityFrame{
				phase:         rec.Event.Phase,
				seq:           rec.Event.MonotonicSeq,
				turnID:        rec.Event.LogicalTurnID,
				progress:      rec.Event.Progress,
				changed:       rec.Event.Cogito.ChangedSinceCheckpoint,
				blocker:       rec.Event.Cogito.Blocker,
				blockerReason: rec.Event.Cogito.BlockerReason,
				safeHandoff:   rec.Event.Cogito.SafeHandoffPoint,
				safeYield:     rec.Event.Cogito.SafeYieldPoint,
				missingFact:   rec.Event.Cogito.MissingFactRef,
			})
		}

		if baseline == nil {
			baseline = frames
			baselineRT = rt
		} else {
			for idx := range baseline {
				if frames[idx] != baseline[idx] {
					t.Errorf("parity mismatch runtime %s vs %s at step %d:\n got:  %+v\n want: %+v",
						rt, baselineRT, idx, frames[idx], baseline[idx])
				}
			}
		}
	}
}

func TestGoldenFixturesParkedReviewerAndFivePlusSixty(t *testing.T) {
	ctx := context.Background()
	fx, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	clk := testClock()
	obs := NewObserver(ObserverConfig{Clock: clk})

	// 1. ParkedReviewer.ReleaseEvent: non-turn trigger must commit cleanly
	// without minting a model turn or requiring MemberName.
	relEv := fx.ParkedReviewer.ReleaseEvent
	if err := obs.ObserveTurn(ctx, relEv); err != nil {
		t.Fatalf("ObserveTurn(ParkedReviewer.ReleaseEvent): %v", err)
	}
	// Duplicate delivery of the exact same non-turn trigger must deduplicate.
	if err := obs.ObserveTurn(ctx, relEv); err != nil {
		t.Fatalf("duplicate ObserveTurn(ParkedReviewer.ReleaseEvent): %v", err)
	}
	stats := obs.Stats()
	if stats.CommittedEvents != 1 || stats.NonTurnTriggers != 1 || stats.DuplicatesSuppressed != 1 || stats.ExtraLLMCalls != 0 {
		t.Fatalf("unexpected stats after parked reviewer trigger: %+v", stats)
	}
	hist := obs.History()
	if len(hist) != 1 || hist[0].Event.Cogito != nil {
		t.Fatalf("non-turn trigger should not fabricate a turn CogitoObservation: %+v", hist)
	}

	// 2. FivePlusSixty golden profiles: verify Evaluator accurately evaluates
	// smaller-profile feasibility against real golden profiles with observed usage.
	smallProf := contract.ResourceProfile{
		ProfileID:       "small-4c-4g",
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassTest,
		Vector:          contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
		MaxRuntime:      5 * time.Minute,
	}
	largeProf := contract.ResourceProfile{
		ProfileID:       "large-8c-8g",
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassTest,
		Vector:          contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
		MaxRuntime:      5 * time.Minute,
	}
	eval := NewEvaluator(EvaluatorConfig{
		Profiles: map[string]contract.ResourceProfile{
			smallProf.ProfileID: smallProf,
			largeProf.ProfileID: largeProf,
		},
	})
	for _, c := range fx.FivePlusSixty.Cases {
		caseObs := NewObserver(ObserverConfig{Clock: clk, Evaluator: eval})
		if err := caseObs.ObserveTurn(ctx, c.Event); err != nil {
			t.Fatalf("FivePlusSixty case %q ObserveTurn(c.Event) failed: %v", c.Name, err)
		}
		if c.SecondConcurrentEvent != nil {
			if err := caseObs.ObserveTurn(ctx, *c.SecondConcurrentEvent); err != nil {
				t.Fatalf("FivePlusSixty case %q ObserveTurn(SecondConcurrentEvent) failed: %v", c.Name, err)
			}
		}

		// Also verify local smaller-profile evaluation against the golden TurnEvent.
		evForEval := c.Event
		evForEval.Cogito = nil
		got, err := eval.EvaluateLocal(ctx, contract.CogitoInput{
			Event:             evForEval,
			ActiveProfileID:   largeProf.ProfileID,
			ActiveVector:      largeProf.Vector,
			AvailableProfiles: []string{largeProf.ProfileID, smallProf.ProfileID},
			ObservedPeakUsage: &contract.ObservedResourceUsage{
				Known:         true,
				PeakCPUMilli:  2000,
				PeakMemoryMiB: 2048,
			},
		})
		if err != nil {
			t.Fatalf("FivePlusSixty case %q EvaluateLocal failed: %v", c.Name, err)
		}
		if !got.SmallerProfileFeasible || got.SuggestedProfileID != smallProf.ProfileID {
			t.Fatalf("FivePlusSixty case %q: expected smaller profile %q, got feasible=%v id=%q",
				c.Name, smallProf.ProfileID, got.SmallerProfileFeasible, got.SuggestedProfileID)
		}
	}
}

func TestNewNonTurnTriggerEvent(t *testing.T) {
	clk := testClock()
	for idx, phase := range []contract.TurnPhase{
		contract.PhaseCapacityRelease,
		contract.PhaseDemandChange,
		contract.PhaseDeadlineAging,
		contract.PhasePressureChange,
		contract.PhaseCancellation,
	} {
		ev, err := NewNonTurnTriggerEvent(clk, NonTurnTriggerSpec{
			Source:             contract.SourcePoolOwner,
			Runtime:            contract.RuntimeExec,
			SessionIncarnation: "pool-inc-1",
			SwarmID:            "swm-01",
			RootSwarmID:        "swm-root",
			Phase:              phase,
			MonotonicSeq:       uint64(idx + 1),
			EvidenceRefs:       []contract.EvidenceRef{OpaqueRef("receipt", string(phase))},
		})
		if err != nil {
			t.Fatalf("NewNonTurnTriggerEvent(%s): %v", phase, err)
		}
		if ev.Phase != phase || ev.MemberName != "" {
			t.Fatalf("unexpected non-turn trigger event: %+v", ev)
		}
	}

	if _, err := NewNonTurnTriggerEvent(clk, NonTurnTriggerSpec{
		Source:             contract.SourceDriver,
		Runtime:            contract.RuntimeCodex,
		SessionIncarnation: "inc-1",
		SwarmID:            "swm-01",
		RootSwarmID:        "swm-root",
		Phase:              contract.PhasePreTurn,
	}); err == nil {
		t.Fatalf("expected non-turn trigger builder to reject PhasePreTurn")
	}
}

func TestRuntimeSpecificWireEvents(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	baseID := func(rt contract.RuntimeKind, role contract.MemberRole) StreamIdentity {
		return StreamIdentity{
			Runtime:            rt,
			Mode:               ModeDriver,
			SessionIncarnation: "inc-wire-" + string(rt),
			SwarmID:            "swm-wire",
			RootSwarmID:        "swm-wire-root",
			MemberName:         "worker-wire",
			MemberRole:         role,
		}
	}

	// Claude rate_limit -> BlockerQuota / ReasonQuotaExhausted; failed_mcp_server -> BlockerCompute / ReasonOwnerUnavailable.
	obs := NewObserver(ObserverConfig{Clock: clk})
	cl := NewClaudeAdapter(baseID(contract.RuntimeClaude, contract.RoleWorker), clk)
	resRL, err := cl.AdaptAndObserve(ctx, obs, ClaudeRawEvent{Type: "rate_limit", RawMetadata: RawMetadata{LogicalTurnID: "turn-rl"}})
	if err != nil || !resRL.Emitted {
		t.Fatalf("claude rate_limit: res=%+v err=%v", resRL, err)
	}
	recRL, _ := obs.Committed(resRL.Event.Source, resRL.Event.EventID)
	if recRL.Event.Cogito.Blocker != contract.BlockerQuota || recRL.Event.Cogito.BlockerReason != contract.ReasonQuotaExhausted {
		t.Fatalf("claude rate_limit blocker mismatch: %+v", recRL.Event.Cogito)
	}
	resMCP, err := cl.AdaptAndObserve(ctx, obs, ClaudeRawEvent{Type: "system", Subtype: "failed_mcp_server", RawMetadata: RawMetadata{LogicalTurnID: "turn-mcp"}})
	if err != nil || !resMCP.Emitted {
		t.Fatalf("claude failed_mcp_server: res=%+v err=%v", resMCP, err)
	}
	recMCP, _ := obs.Committed(resMCP.Event.Source, resMCP.Event.EventID)
	if recMCP.Event.Cogito.Blocker != contract.BlockerCompute || recMCP.Event.Cogito.BlockerReason != contract.ReasonOwnerUnavailable {
		t.Fatalf("claude failed_mcp_server blocker mismatch: %+v", recMCP.Event.Cogito)
	}

	// Codex requestApproval -> BlockerPermission / ReasonAuthorityExceeded; requestUserInput -> BlockerInput / ReasonWaitingInput.
	cx := NewCodexAdapter(baseID(contract.RuntimeCodex, contract.RoleWorker), clk)
	resApp, err := cx.AdaptAndObserve(ctx, obs, CodexRawEvent{Method: "requestApproval", RawMetadata: RawMetadata{LogicalTurnID: "turn-app"}})
	if err != nil || !resApp.Emitted {
		t.Fatalf("codex requestApproval: res=%+v err=%v", resApp, err)
	}
	recApp, _ := obs.Committed(resApp.Event.Source, resApp.Event.EventID)
	if recApp.Event.Cogito.Blocker != contract.BlockerPermission || recApp.Event.Cogito.BlockerReason != contract.ReasonAuthorityExceeded {
		t.Fatalf("codex requestApproval blocker mismatch: %+v", recApp.Event.Cogito)
	}
	resIn, err := cx.AdaptAndObserve(ctx, obs, CodexRawEvent{Method: "requestUserInput", RawMetadata: RawMetadata{LogicalTurnID: "turn-in"}})
	if err != nil || !resIn.Emitted {
		t.Fatalf("codex requestUserInput: res=%+v err=%v", resIn, err)
	}
	recIn, _ := obs.Committed(resIn.Event.Source, resIn.Event.EventID)
	if recIn.Event.Cogito.Blocker != contract.BlockerInput || recIn.Event.Cogito.BlockerReason != contract.ReasonWaitingInput {
		t.Fatalf("codex requestUserInput blocker mismatch: %+v", recIn.Event.Cogito)
	}

	// Cursor unexpected EOF -> PhaseInterrupted; clean EOF -> PhasePostTurn.
	cu := NewCursorAdapter(baseID(contract.RuntimeCursor, contract.RoleWorker), clk)
	resUnexp, err := cu.AdaptAndObserve(ctx, obs, CursorRawEvent{Type: "eof", UnexpectedEOF: true, RawMetadata: RawMetadata{LogicalTurnID: "turn-eof1"}})
	if err != nil || resUnexp.Event.Phase != contract.PhaseInterrupted {
		t.Fatalf("cursor unexpected EOF: res=%+v err=%v", resUnexp, err)
	}
	resClean, err := cu.AdaptAndObserve(ctx, obs, CursorRawEvent{Type: "eof", UnexpectedEOF: false, RawMetadata: RawMetadata{LogicalTurnID: "turn-eof2"}})
	if err != nil || resClean.Event.Phase != contract.PhasePostTurn {
		t.Fatalf("cursor clean EOF: res=%+v err=%v", resClean, err)
	}

	// Exec process_exit 0 -> PhasePostTurn, non-zero -> PhaseFailed.
	ex := NewExecAdapter(baseID(contract.RuntimeExec, contract.RoleExec), clk)
	resEx0, err := ex.AdaptAndObserve(ctx, obs, ExecRawEvent{Type: "process_exit", ExitCode: 0, ZeroLLMTokens: true, RawMetadata: RawMetadata{LogicalTurnID: "turn-ex0"}})
	if err != nil || resEx0.Event.Phase != contract.PhasePostTurn {
		t.Fatalf("exec exit 0: res=%+v err=%v", resEx0, err)
	}
	resEx1, err := ex.AdaptAndObserve(ctx, obs, ExecRawEvent{Type: "process_exit", ExitCode: 137, ZeroLLMTokens: true, RawMetadata: RawMetadata{LogicalTurnID: "turn-ex1", RawErrorMessage: "killed (signal 9) OOM"}})
	if err != nil || resEx1.Event.Phase != contract.PhaseFailed {
		t.Fatalf("exec exit 137: res=%+v err=%v", resEx1, err)
	}
	recEx1, _ := obs.Committed(resEx1.Event.Source, resEx1.Event.EventID)
	if recEx1.Event.Cogito.Blocker != contract.BlockerCompute || recEx1.Event.Cogito.BlockerReason != contract.ReasonWaitingMemory {
		t.Fatalf("exec OOM classification mismatch: %+v", recEx1.Event.Cogito)
	}

	// Antigravity hook_pre_invocation with PreInvocationSkipped=true keeps MissingHook=true.
	ag := NewAntigravityAdapter(baseID(contract.RuntimeAntigravity, contract.RoleWorker), clk)
	resAG, err := ag.AdaptAndObserve(ctx, obs, AntigravityRawEvent{Kind: "hook_pre_invocation", PreInvocationSkipped: true, RawMetadata: RawMetadata{LogicalTurnID: "turn-ag"}})
	if err != nil || !resAG.Event.MissingHook || resAG.Event.CoverageGapReason != contract.ReasonCoverageGap {
		t.Fatalf("antigravity PreInvocationSkipped must set MissingHook=true: res=%+v err=%v", resAG, err)
	}
}

func TestAdapterIsErrorIsDeltaAndHookMissingHookConsistency(t *testing.T) {
	ctx := context.Background()
	clk := testClock()

	baseID := func(rt contract.RuntimeKind) StreamIdentity {
		return StreamIdentity{
			Runtime:            rt,
			Mode:               ModeDriver, // even under ModeDriver, hook_* events must flag MissingHook=true
			SessionIncarnation: "inc-cons-" + string(rt),
			SwarmID:            "swm-cons",
			RootSwarmID:        "swm-cons-root",
			MemberName:         "worker-cons",
			MemberRole:         contract.RoleWorker,
		}
	}

	// 1. tool_result{IsError: true} across Claude, Cursor, OpenCode MUST emit
	// PhaseFailed whether or not CheckpointPayload / Progress is populated
	// (never silently dropped as IgnoreStatusNoise or misclassified as PhaseCheckpoint).
	t.Run("tool_result_is_error_emits_failed_all_three", func(t *testing.T) {
		obs := NewObserver(ObserverConfig{Clock: clk})
		metas := []RawMetadata{
			{LogicalTurnID: "turn-err-empty", RawErrorMessage: "command exited 1"},
			{LogicalTurnID: "turn-err-cp", CheckpointPayload: "partial-state", Progress: contract.ProgressDelta{VerifiedCheckpoints: 1}},
		}
		for _, meta := range metas {
			cl := NewClaudeAdapter(baseID(contract.RuntimeClaude), clk)
			rCl, err := cl.AdaptAndObserve(ctx, obs, ClaudeRawEvent{Type: "tool_result", IsError: true, RawMetadata: meta})
			if err != nil || !rCl.Emitted || rCl.Event.Phase != contract.PhaseFailed {
				t.Fatalf("claude tool_result IsError=true: res=%+v err=%v", rCl, err)
			}

			cu := NewCursorAdapter(baseID(contract.RuntimeCursor), clk)
			rCu, err := cu.AdaptAndObserve(ctx, obs, CursorRawEvent{Type: "tool_result", IsError: true, RawMetadata: meta})
			if err != nil || !rCu.Emitted || rCu.Event.Phase != contract.PhaseFailed {
				t.Fatalf("cursor tool_result IsError=true: res=%+v err=%v", rCu, err)
			}

			oc := NewOpenCodeAdapter(baseID(contract.RuntimeOpenCode), clk)
			rOc, err := oc.AdaptAndObserve(ctx, obs, OpenCodeRawEvent{Type: "tool_result", IsError: true, RawMetadata: meta})
			if err != nil || !rOc.Emitted || rOc.Event.Phase != contract.PhaseFailed {
				t.Fatalf("opencode tool_result IsError=true: res=%+v err=%v", rOc, err)
			}

			// OpenCode hook_post_tool_use with IsError=true must also emit PhaseFailed + MissingHook=true.
			rOcHook, err := oc.AdaptAndObserve(ctx, obs, OpenCodeRawEvent{Type: "hook_post_tool_use", IsError: true, RawMetadata: meta})
			if err != nil || !rOcHook.Emitted || rOcHook.Event.Phase != contract.PhaseFailed || !rOcHook.Event.MissingHook {
				t.Fatalf("opencode hook_post_tool_use IsError=true: res=%+v err=%v", rOcHook, err)
			}
		}
	})

	// 2. Claude system{Subtype: "init", IsError: true} (matching claude/transport.go:693-700
	// failed MCP server init) and Cursor/OpenCode system{IsError: true} MUST emit PhaseFailed.
	t.Run("system_init_is_error_emits_failed", func(t *testing.T) {
		obs := NewObserver(ObserverConfig{Clock: clk})

		cl := NewClaudeAdapter(baseID(contract.RuntimeClaude), clk)
		rInitErr, err := cl.AdaptAndObserve(ctx, obs, ClaudeRawEvent{
			Type:            "system",
			Subtype:         "init",
			IsError:         true,
			FailedMCPServer: "nectere",
			RawMetadata:     RawMetadata{LogicalTurnID: "turn-sys-err", RawErrorMessage: `claude: mcp_server "nectere" failed`},
		})
		if err != nil || !rInitErr.Emitted || rInitErr.Event.Phase != contract.PhaseFailed {
			t.Fatalf("claude system init IsError=true must emit PhaseFailed: res=%+v err=%v", rInitErr, err)
		}
		recInit, _ := obs.Committed(rInitErr.Event.Source, rInitErr.Event.EventID)
		if recInit.Event.Cogito.Blocker != contract.BlockerCompute || recInit.Event.Cogito.BlockerReason != contract.ReasonOwnerUnavailable {
			t.Fatalf("claude system init IsError=true expected owner_unavailable blocker, got %+v", recInit.Event.Cogito)
		}

		// Also without FailedMCPServer populated, just Type:"system", Subtype:"init", IsError:true.
		rInitErr2, err := cl.AdaptAndObserve(ctx, obs, ClaudeRawEvent{
			Type:        "system",
			Subtype:     "init",
			IsError:     true,
			RawMetadata: RawMetadata{LogicalTurnID: "turn-sys-err-2"},
		})
		if err != nil || !rInitErr2.Emitted || rInitErr2.Event.Phase != contract.PhaseFailed {
			t.Fatalf("claude system init IsError=true (no FailedMCPServer) must emit PhaseFailed: res=%+v err=%v", rInitErr2, err)
		}

		cu := NewCursorAdapter(baseID(contract.RuntimeCursor), clk)
		rCuSys, err := cu.AdaptAndObserve(ctx, obs, CursorRawEvent{Type: "system", IsError: true})
		if err != nil || !rCuSys.Emitted || rCuSys.Event.Phase != contract.PhaseFailed {
			t.Fatalf("cursor system IsError=true must emit PhaseFailed: res=%+v err=%v", rCuSys, err)
		}

		oc := NewOpenCodeAdapter(baseID(contract.RuntimeOpenCode), clk)
		rOcSys, err := oc.AdaptAndObserve(ctx, obs, OpenCodeRawEvent{Type: "system", IsError: true})
		if err != nil || !rOcSys.Emitted || rOcSys.Event.Phase != contract.PhaseFailed {
			t.Fatalf("opencode system IsError=true must emit PhaseFailed: res=%+v err=%v", rOcSys, err)
		}
	})

	// 3. IsDelta=true on ANY event type in Claude/Cursor/OpenCode MUST be ignored
	// as IgnoreTokenDelta without minting a turn or advancing LastSeq.
	t.Run("is_delta_suppresses_non_assistant_types", func(t *testing.T) {
		cl := NewClaudeAdapter(baseID(contract.RuntimeClaude), clk)
		for _, typ := range []string{"result", "tool_result", "turn_start", "checkpoint"} {
			res, err := cl.Normalize(ClaudeRawEvent{Type: typ, IsDelta: true})
			if err != nil || res.Emitted || !res.Ignored || res.IgnoreReason != IgnoreTokenDelta {
				t.Fatalf("claude %s IsDelta=true not suppressed: res=%+v err=%v", typ, res, err)
			}
		}
		if cl.LastSeq() != 0 {
			t.Fatalf("claude IsDelta advanced seq to %d", cl.LastSeq())
		}

		cu := NewCursorAdapter(baseID(contract.RuntimeCursor), clk)
		for _, typ := range []string{"result", "tool_result", "turn_start", "checkpoint"} {
			res, err := cu.Normalize(CursorRawEvent{Type: typ, IsDelta: true})
			if err != nil || res.Emitted || !res.Ignored || res.IgnoreReason != IgnoreTokenDelta {
				t.Fatalf("cursor %s IsDelta=true not suppressed: res=%+v err=%v", typ, res, err)
			}
		}
		if cu.LastSeq() != 0 {
			t.Fatalf("cursor IsDelta advanced seq to %d", cu.LastSeq())
		}

		oc := NewOpenCodeAdapter(baseID(contract.RuntimeOpenCode), clk)
		for _, typ := range []string{"result", "tool_result", "turn_start", "checkpoint"} {
			res, err := oc.Normalize(OpenCodeRawEvent{Type: typ, IsDelta: true})
			if err != nil || res.Emitted || !res.Ignored || res.IgnoreReason != IgnoreTokenDelta {
				t.Fatalf("opencode %s IsDelta=true not suppressed: res=%+v err=%v", typ, res, err)
			}
		}
		if oc.LastSeq() != 0 {
			t.Fatalf("opencode IsDelta advanced seq to %d", oc.LastSeq())
		}
	})

	// 4. Every hook_* event across all 5 model runtimes MUST consistently set
	// MissingHook=true and CoverageGapReason=ReasonCoverageGap even under ModeDriver.
	t.Run("all_hook_events_set_missing_hook_consistently", func(t *testing.T) {
		cpMeta := RawMetadata{
			LogicalTurnID:     "turn-hook-parity",
			Progress:          contract.ProgressDelta{VerifiedCheckpoints: 1},
			CheckpointPayload: "cp-hook",
		}
		cases := []struct {
			name string
			rt   contract.RuntimeKind
			raw  any
		}{
			{"antigravity/hook_session_start", contract.RuntimeAntigravity, AntigravityRawEvent{Kind: "hook_session_start"}},
			{"antigravity/hook_pre_invocation", contract.RuntimeAntigravity, AntigravityRawEvent{Kind: "hook_pre_invocation"}},
			{"antigravity/hook_post_tool_use", contract.RuntimeAntigravity, AntigravityRawEvent{Kind: "hook_post_tool_use", VerifiedCheckpoint: true, RawMetadata: cpMeta}},
			{"antigravity/hook_stop", contract.RuntimeAntigravity, AntigravityRawEvent{Kind: "hook_stop"}},
			{"claude/hook_user_prompt_submit", contract.RuntimeClaude, ClaudeRawEvent{Type: "hook_user_prompt_submit"}},
			{"claude/hook_post_tool_use_failure", contract.RuntimeClaude, ClaudeRawEvent{Type: "hook_post_tool_use_failure"}},
			{"claude/hook_stop", contract.RuntimeClaude, ClaudeRawEvent{Type: "hook_stop"}},
			{"codex/hook_session_start", contract.RuntimeCodex, CodexRawEvent{Method: "hook_session_start"}},
			{"codex/hook_pre_invocation", contract.RuntimeCodex, CodexRawEvent{Method: "hook_pre_invocation"}},
			{"codex/hook_stop", contract.RuntimeCodex, CodexRawEvent{Method: "hook_stop"}},
			{"cursor/hook_before_submit_prompt", contract.RuntimeCursor, CursorRawEvent{Type: "hook_before_submit_prompt"}},
			{"cursor/hook_post_tool_use_failure", contract.RuntimeCursor, CursorRawEvent{Type: "hook_post_tool_use_failure"}},
			{"cursor/hook_stop", contract.RuntimeCursor, CursorRawEvent{Type: "hook_stop"}},
			{"opencode/hook_pre_invocation", contract.RuntimeOpenCode, OpenCodeRawEvent{Type: "hook_pre_invocation"}},
			{"opencode/hook_post_tool_use", contract.RuntimeOpenCode, OpenCodeRawEvent{Type: "hook_post_tool_use", VerifiedCheckpoint: true, RawMetadata: cpMeta}},
			{"opencode/hook_stop", contract.RuntimeOpenCode, OpenCodeRawEvent{Type: "hook_stop"}},
		}

		for _, tc := range cases {
			adapter, err := NewRuntimeAdapter(baseID(tc.rt), clk)
			if err != nil {
				t.Fatalf("%s: NewRuntimeAdapter: %v", tc.name, err)
			}
			res, err := adapter.Adapt(tc.raw)
			if err != nil || !res.Emitted {
				t.Fatalf("%s: Adapt failed: res=%+v err=%v", tc.name, res, err)
			}
			if !res.Event.MissingHook || res.Event.CoverageGapReason != contract.ReasonCoverageGap {
				t.Fatalf("%s: hook event under ModeDriver must set MissingHook=true & ReasonCoverageGap, got missing=%v reason=%q",
					tc.name, res.Event.MissingHook, res.Event.CoverageGapReason)
			}
		}
	})
}
