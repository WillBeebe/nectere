package harness

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTurnObserver_ParseSwarmMemberTags(t *testing.T) {
	tests := []struct {
		name       string
		tags       []string
		wantSwarm  string
		wantMember string
	}{
		{
			name:       "nexum_swarm_and_member",
			tags:       []string{"nectere", "nexum-swarm:swm-1", "member:worker-a"},
			wantSwarm:  "swm-1",
			wantMember: "worker-a",
		},
		{
			name:       "nexum_swarm_precedence_over_swarm",
			tags:       []string{"swarm:swm-fallback", "nexum-swarm:swm-primary", "member:worker-p"},
			wantSwarm:  "swm-primary",
			wantMember: "worker-p",
		},
		{
			name:       "nexum_swarm_first_then_swarm_ignored",
			tags:       []string{"nexum-swarm:swm-primary", "swarm:swm-fallback", "member:ver-1"},
			wantSwarm:  "swm-primary",
			wantMember: "ver-1",
		},
		{
			name:       "swarm_fallback_and_trimmed_whitespace",
			tags:       []string{" swarm: swm-fb ", " member: coord "},
			wantSwarm:  "swm-fb",
			wantMember: "coord",
		},
		{
			name:       "empty_values_ignored",
			tags:       []string{"nexum-swarm: ", "member:", "unrelated"},
			wantSwarm:  "",
			wantMember: "",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotSwarm, gotMember := ParseSwarmMemberTags(tc.tags)
			if gotSwarm != tc.wantSwarm || gotMember != tc.wantMember {
				t.Fatalf("ParseSwarmMemberTags(%v) = (%q, %q), want (%q, %q)", tc.tags, gotSwarm, gotMember, tc.wantSwarm, tc.wantMember)
			}
		})
	}
}

func TestTurnObserver_ShouldSuppressAndEmitTurnEvent(t *testing.T) {
	suppressed := []DriverTurnEvent{
		{Host: HostClaude, Kind: ""},
		{Host: HostClaude, Kind: TurnEventResult, IsDelta: true},
		{Host: HostClaude, Kind: "assistant"},
		{Host: HostClaude, Kind: "thinking"},
		{Host: HostCodex, Kind: "item/agentMessage/delta"},
		{Host: HostCodex, Kind: "item/plan/delta"},
		{Host: HostCodex, Kind: "item/commandExecution/outputDelta"},
		{Host: HostCodex, Kind: "thread/tokenUsage/updated"},
		{Host: HostCodex, Kind: "item/started"},
		{Host: HostCodex, Kind: TurnEventThreadStatus, TurnStatus: "running"},
		{Host: HostOpenCode, Kind: TurnEventStepFinish},
		{Host: HostCursor, Kind: TurnEventToolCall, IsError: false},
		{Host: HostClaude, Kind: "heartbeat"},
		{Host: HostClaude, Kind: "ping"},
		{Host: HostClaude, Kind: "decision_echo"},
	}
	for _, ev := range suppressed {
		if !ShouldSuppressDriverTurnEvent(ev) {
			t.Fatalf("expected suppression for %+v", ev)
		}
	}

	allowed := []DriverTurnEvent{
		{Host: HostClaude, ConversationID: "c1", TurnID: "t1", Kind: TurnEventTurnStart},
		{Host: HostClaude, ConversationID: "c1", TurnID: "t1", Kind: TurnEventResult},
		{Host: HostCursor, ConversationID: "c1", TurnID: "t1", Kind: TurnEventToolCall, IsError: true},
		{Host: HostOpenCode, ConversationID: "c1", TurnID: "t1", Kind: TurnEventToolCall, IsError: true},
		{Host: HostCodex, ConversationID: "c1", TurnID: "t1", Kind: TurnEventThreadStatus, TurnStatus: "systemError"},
		{Host: HostCodex, ConversationID: "c1", TurnID: "t1", Kind: TurnEventRequestApproval},
		{Host: HostAntigravity, ConversationID: "c1", TurnID: "t1", Kind: TurnEventSendMessage},
		{Host: HostClaude, ConversationID: "c1", TurnID: "t1", Kind: TurnEventEOF, UnexpectedEOF: true},
	}

	// Nil sink must be a safe no-op.
	EmitTurnEvent(nil, allowed[0])

	var received []DriverTurnEvent
	sink := func(ev DriverTurnEvent) {
		received = append(received, ev)
	}
	for _, ev := range suppressed {
		EmitTurnEvent(sink, ev)
	}
	if len(received) != 0 {
		t.Fatalf("expected 0 received events for suppressed chatter, got %d", len(received))
	}

	before := time.Now().UTC().Add(-time.Second)
	for _, ev := range allowed {
		EmitTurnEvent(sink, ev)
	}
	if len(received) != len(allowed) {
		t.Fatalf("expected %d emitted events, got %d", len(allowed), len(received))
	}
	for i, ev := range received {
		if ev.ObservedAtUTC.Before(before) {
			t.Fatalf("event %d missing UTC ObservedAtUTC: %+v", i, ev)
		}
	}
}

func TestTurnObserver_TurnStreamTrackerEOFAndConcurrency(t *testing.T) {
	t.Run("terminal_result_suppresses_trailing_eof", func(t *testing.T) {
		tr := NewTurnStreamTracker("gen-1")
		if tr.SawTerminal() {
			t.Fatal("expected SawTerminal=false initially")
		}
		if !tr.MarkTerminal() {
			t.Fatal("expected first MarkTerminal=true")
		}
		if tr.MarkTerminal() {
			t.Fatal("expected second MarkTerminal=false")
		}
		if _, emit := tr.EOFEvent(DriverTurnEvent{Host: HostClaude, ConversationID: "c1"}, false, false); emit {
			t.Fatal("expected trailing EOF after result to be suppressed")
		}
	})

	t.Run("unexpected_eof_without_terminal_emits_unexpected_eof", func(t *testing.T) {
		tr := NewTurnStreamTracker("gen-2")
		ev, emit := tr.EOFEvent(DriverTurnEvent{Host: HostOpenCode, ConversationID: "c2"}, true, false)
		if !emit || ev.Kind != TurnEventEOF || !ev.UnexpectedEOF || ev.TurnID != "gen-2" {
			t.Fatalf("unexpected EOFEvent result: emit=%v ev=%+v", emit, ev)
		}
		if _, emit2 := tr.EOFEvent(DriverTurnEvent{Host: HostOpenCode, ConversationID: "c2"}, true, false); emit2 {
			t.Fatal("expected second EOFEvent call to be suppressed")
		}
	})

	t.Run("canceled_stream_without_terminal_emits_canceled", func(t *testing.T) {
		tr := NewTurnStreamTracker("gen-3")
		ev, emit := tr.EOFEvent(DriverTurnEvent{Host: HostCursor, ConversationID: "c3"}, false, true)
		if !emit || ev.Kind != TurnEventCanceled || ev.UnexpectedEOF || ev.TurnID != "gen-3" {
			t.Fatalf("unexpected canceled EOFEvent result: emit=%v ev=%+v", emit, ev)
		}
	})

	t.Run("concurrent_eof_and_terminal_emits_at_most_once", func(t *testing.T) {
		tr := NewTurnStreamTracker("gen-race")
		var emitted atomic.Int64
		var wg sync.WaitGroup
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				if idx%2 == 0 {
					if _, ok := tr.EOFEvent(DriverTurnEvent{Host: HostClaude, ConversationID: "c-race"}, true, false); ok {
						emitted.Add(1)
					}
				} else if tr.MarkTerminal() {
					emitted.Add(1)
				}
			}(i)
		}
		wg.Wait()
		if got := emitted.Load(); got != 1 {
			t.Fatalf("expected exactly 1 terminal transition under race, got %d", got)
		}
	})
}
